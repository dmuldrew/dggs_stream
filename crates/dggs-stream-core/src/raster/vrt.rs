//! The parts of a GDAL VRT mosaic that name its source files.

/// A VRT raster: its size and bands.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Vrt {
    pub size: Option<(f64, f64)>,
    pub bands: Vec<VrtBand>,
}

#[derive(Debug, Default, PartialEq)]
pub(crate) struct VrtBand {
    pub number: Option<usize>,
    pub sources: Vec<VrtSource>,
}

/// One source of a band. Rectangles are `[xOff, yOff, xSize, ySize]`.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct VrtSource {
    pub file: String,
    /// The text of `<SourceBand>`: a number, or a mask such as `mask,1`.
    pub band: Option<String>,
    /// The size of the source file, from `<SourceProperties>`.
    pub size: Option<(f64, f64)>,
    pub src_rect: Option<[f64; 4]>,
    pub dst_rect: Option<[f64; 4]>,
}

/// Parse a VRT document; `None` if it is not well formed. Only sources of the dataset's own
/// bands are read: a `<MaskBand>` or `<Overview>` names files that are not part of a mosaic.
pub(crate) fn parse_vrt(xml: &str) -> Option<Vrt> {
    let mut vrt = Vrt::default();
    let mut path: Vec<&str> = Vec::new();
    let mut text = String::new();
    let mut rest = xml;
    while let Some(open) = rest.find('<') {
        text.push_str(&unescape(&rest[..open]));
        rest = &rest[open..];
        if let Some(after) = rest.strip_prefix("<!--") {
            rest = &after[after.find("-->")? + 3..];
            continue;
        }
        if let Some(after) = rest.strip_prefix("<![CDATA[") {
            let end = after.find("]]>")?;
            text.push_str(&after[..end]);
            rest = &after[end + 3..];
            continue;
        }
        let end = tag_end(rest)?;
        let tag = &rest[1..end];
        rest = &rest[end + 1..];
        if tag.starts_with(['?', '!']) {
            continue;
        }
        if let Some(name) = tag.strip_prefix('/') {
            if path.last() != Some(&name.trim_end()) {
                return None;
            }
            close(&mut vrt, &path, text.trim());
            path.pop();
        } else {
            let (tag, empty) = match tag.strip_suffix('/') {
                Some(tag) => (tag, true),
                None => (tag, false),
            };
            let (name, attributes) = tag.split_once(char::is_whitespace).unwrap_or((tag, ""));
            path.push(name);
            start(&mut vrt, &path, attributes);
            if empty {
                path.pop();
            }
        }
        text.clear();
    }
    path.is_empty().then_some(vrt)
}

/// The `>` that ends the tag at the start of `s`, outside quoted attribute values.
fn tag_end(s: &str) -> Option<usize> {
    let mut quote = None;
    s.bytes().position(|b| {
        match quote {
            Some(q) if b == q => quote = None,
            Some(_) => {}
            None if matches!(b, b'"' | b'\'') => quote = Some(b),
            None => return b == b'>',
        }
        false
    })
}

fn start(vrt: &mut Vrt, path: &[&str], attributes: &str) {
    let number = |name: &str| attribute(attributes, name)?.trim().parse::<f64>().ok();
    let size = || Some((number("rasterXSize")?, number("rasterYSize")?));
    match path {
        ["VRTDataset"] => vrt.size = size(),
        ["VRTDataset", "VRTRasterBand"] => vrt.bands.push(VrtBand {
            number: attribute(attributes, "band").and_then(|v| v.trim().parse().ok()),
            sources: Vec::new(),
        }),
        ["VRTDataset", "VRTRasterBand", source] if is_source(source) => {
            if let Some(band) = vrt.bands.last_mut() {
                band.sources.push(VrtSource::default());
            }
        }
        ["VRTDataset", "VRTRasterBand", source, element] if is_source(source) => {
            let Some(source) = vrt.bands.last_mut().and_then(|b| b.sources.last_mut()) else {
                return;
            };
            let rect = || {
                Some([
                    number("xOff")?,
                    number("yOff")?,
                    number("xSize")?,
                    number("ySize")?,
                ])
            };
            match *element {
                "SourceProperties" => {
                    source.size = number("RasterXSize").zip(number("RasterYSize"));
                }
                "SrcRect" => source.src_rect = rect(),
                "DstRect" => source.dst_rect = rect(),
                _ => {}
            }
        }
        _ => {}
    }
}

fn close(vrt: &mut Vrt, path: &[&str], text: &str) {
    let ["VRTDataset", "VRTRasterBand", source, element] = path else {
        return;
    };
    if !is_source(source) {
        return;
    }
    let Some(source) = vrt.bands.last_mut().and_then(|b| b.sources.last_mut()) else {
        return;
    };
    match *element {
        "SourceFilename" => source.file = text.to_string(),
        "SourceBand" => source.band = Some(text.to_string()),
        _ => {}
    }
}

/// `SimpleSource`, `ComplexSource`, `AveragedSource`, `KernelFilteredSource`, ...
fn is_source(element: &str) -> bool {
    element.ends_with("Source")
}

/// The unescaped value of `name` in a tag's attributes.
fn attribute(mut attributes: &str, name: &str) -> Option<String> {
    loop {
        let (key, after) = attributes.split_once('=')?;
        let after = after.trim_start();
        let quote = after.chars().next().filter(|c| matches!(c, '"' | '\''))?;
        let (value, rest) = after[1..].split_once(quote)?;
        if key.trim() == name {
            return Some(unescape(value));
        }
        attributes = rest;
    }
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        let decoded = rest.find(';').and_then(|end| {
            let c = match &rest[1..end] {
                "amp" => '&',
                "lt" => '<',
                "gt" => '>',
                "quot" => '"',
                "apos" => '\'',
                entity => {
                    let code = entity.strip_prefix('#')?;
                    let code = match code.strip_prefix(['x', 'X']) {
                        Some(hex) => u32::from_str_radix(hex, 16),
                        None => code.parse(),
                    };
                    char::from_u32(code.ok()?)?
                }
            };
            Some((c, end + 1))
        });
        let (c, len) = decoded.unwrap_or(('&', 1));
        out.push(c);
        rest = &rest[len..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_sources_of_the_bands_only() {
        let vrt = parse_vrt(
            r#"<?xml version="1.0"?>
<!-- <SourceFilename>comment.tif</SourceFilename> -->
<VRTDataset rasterXSize="20" rasterYSize='10'>
  <Metadata><MDI key="a > b">x</MDI></Metadata>
  <VRTRasterBand dataType="Byte" band="2">
    <Overview><SourceFilename>o.ovr</SourceFilename><SourceBand>1</SourceBand></Overview>
    <ComplexSource>
      <SourceFilename relativeToVRT="1">a &amp; b&#x21;.tif</SourceFilename>
      <SourceBand>2</SourceBand>
      <SourceProperties RasterXSize="7" RasterYSize="8" DataType="Byte" />
      <SrcRect xOff="0" yOff="1" xSize="2.5" ySize="3"/>
      <DstRect xOff="4" yOff="5" xSize="6" ySize="7"/>
    </ComplexSource>
  </VRTRasterBand>
  <MaskBand><VRTRasterBand dataType="Byte"><SimpleSource>
    <SourceFilename>mask.tif</SourceFilename><SourceBand>mask,1</SourceBand>
  </SimpleSource></VRTRasterBand></MaskBand>
</VRTDataset>
"#,
        );
        let expected = Vrt {
            size: Some((20.0, 10.0)),
            bands: vec![VrtBand {
                number: Some(2),
                sources: vec![VrtSource {
                    file: "a & b!.tif".into(),
                    band: Some("2".into()),
                    size: Some((7.0, 8.0)),
                    src_rect: Some([0.0, 1.0, 2.5, 3.0]),
                    dst_rect: Some([4.0, 5.0, 6.0, 7.0]),
                }],
            }],
        };
        assert_eq!(vrt, Some(expected));
        for malformed in [
            "<VRTDataset>",
            "<VRTDataset></Other>",
            "<VRTDataset",
            "<a><!-- </a>",
        ] {
            assert_eq!(parse_vrt(malformed), None, "{malformed}");
        }
    }
}
