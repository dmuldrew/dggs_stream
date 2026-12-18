//! Disk-backed staging for unordered Arrow and Parquet pixels. Each block includes a
//! one-row halo so the planning and aggregation passes see identical neighbours.
use super::{SwathBatchReader, SwathConfig, SwathGranule, SwathScanlineSource};
use crate::error::{DggsStreamError, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use tempfile::TempDir;

pub struct SwathPixel {
    pub row: usize,
    pub col: usize,
    pub lon: f64,
    pub lat: f64,
    pub val: f64,
    pub lb: Option<[f64; 4]>,
    pub latb: Option<[f64; 4]>,
    pub qa: Option<f64>,
    pub qf: Option<u64>,
    pub time: Option<i64>,
    pub vz: Option<f64>,
}

#[derive(Default)]
struct Shape {
    source_id: u32,
    priority: u32,
    rows: usize,
    cols: usize,
    blocks: BTreeSet<usize>,
    bounds: bool,
    time: bool,
}

type Key = (u32, usize);
pub struct SwathSpool {
    dir: TempDir,
    identities: BTreeMap<(u32, bool), u32>,
    shapes: BTreeMap<u32, Shape>,
    writers: BTreeMap<Key, BufWriter<File>>,
    size: usize,
    detector: Option<usize>,
}

fn invalid(msg: &str) -> DggsStreamError {
    DggsStreamError::InvalidParameter(msg.into())
}

impl SwathSpool {
    pub fn new(config: &SwathConfig, detector: Option<usize>) -> Result<Self> {
        config.validate()?;
        if detector == Some(0) {
            return Err(invalid("detector_rows must be positive"));
        }
        let dir = match &config.spill_directory {
            Some(d) => tempfile::tempdir_in(d)?,
            None => tempfile::tempdir()?,
        };
        Ok(Self {
            dir,
            identities: BTreeMap::new(),
            shapes: BTreeMap::new(),
            writers: BTreeMap::new(),
            size: config.block_scanlines,
            detector,
        })
    }
    fn path(&self, (id, b): Key) -> std::path::PathBuf {
        self.dir.path().join(format!("{id}-{b}"))
    }
    fn flush(&mut self) -> Result<()> {
        for (_, mut writer) in std::mem::take(&mut self.writers) {
            writer.flush()?;
        }
        Ok(())
    }
    fn writer(&mut self, key: Key) -> Result<&mut BufWriter<File>> {
        if self.writers.len() >= 8 && !self.writers.contains_key(&key) {
            self.flush()?;
        }
        let path = self.dir.path();
        Ok(match self.writers.entry(key) {
            std::collections::btree_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::btree_map::Entry::Vacant(e) => e.insert(BufWriter::new(
                OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path.join(format!("{}-{}", key.0, key.1)))?,
            )),
        })
    }
    pub fn push(&mut self, id: u32, p: SwathPixel) -> Result<()> {
        self.push_source(id, false, p)
    }

    /// File ordinals and explicit granule IDs occupy separate namespaces.
    pub fn push_source(&mut self, id: u32, implicit: bool, p: SwathPixel) -> Result<()> {
        let next =
            u32::try_from(self.identities.len()).map_err(|_| invalid("too many granules"))?;
        let source_id = id;
        let id = *self.identities.entry((id, implicit)).or_insert(next);
        let b = p.row / self.size;
        let shape = self.shapes.entry(id).or_default();
        shape.source_id = source_id;
        shape.rows = shape.rows.max(
            p.row
                .checked_add(1)
                .ok_or_else(|| invalid("invalid scanline"))?,
        );
        shape.cols = shape.cols.max(
            p.col
                .checked_add(1)
                .ok_or_else(|| invalid("invalid pixel"))?,
        );
        shape.blocks.insert(b);
        shape.bounds |= p.lb.is_some();
        shape.time |= p.time.is_some();
        let flags = u8::from(p.time.is_some())
            | (u8::from(p.qf.is_some()) << 1)
            | (u8::from(p.lb.is_some()) << 2);
        let mut buf = Vec::with_capacity(137);
        buf.push(flags);
        for x in [
            p.row as u64,
            p.col as u64,
            p.lon.to_bits(),
            p.lat.to_bits(),
            p.val.to_bits(),
            p.qa.unwrap_or(f64::NAN).to_bits(),
            p.vz.unwrap_or(f64::NAN).to_bits(),
            p.time.unwrap_or_default() as u64,
            p.qf.unwrap_or_default(),
        ] {
            buf.extend(x.to_le_bytes());
        }
        if let (Some(xs), Some(ys)) = (p.lb, p.latb) {
            for v in xs.into_iter().chain(ys) {
                buf.extend(v.to_le_bytes());
            }
        } else if p.lb.is_some() != p.latb.is_some() {
            return Err(invalid("incomplete pixel bounds"));
        }
        for k in p.row.saturating_sub(1) / self.size..=(p.row + 1) / self.size {
            self.writer((id, k))?.write_all(&buf)?;
        }
        Ok(())
    }
    pub fn finish(mut self, config: SwathConfig) -> Result<SwathBatchReader> {
        config.validate()?;
        if config.block_scanlines != self.size {
            return Err(invalid("swath block size changed during staging"));
        }
        self.flush()?;
        if config.composite.is_binned() && self.shapes.values().any(|s| !s.time) {
            return Err(invalid(
                "composite scans require 'times_ms' / 'time' on every swath granule",
            ));
        }
        // Preserve numeric sweep priority, breaking collisions in favor of explicit IDs.
        for (rank, id) in self.identities.values().enumerate() {
            self.shapes.get_mut(id).unwrap().priority = rank as u32;
        }
        let source = SwathScanlineSource::from_spool(self, &config)?;
        SwathBatchReader::from_source(source, config)
    }
    pub(super) fn layout(&self) -> impl Iterator<Item = (u32, usize, &BTreeSet<usize>)> {
        self.identities.values().map(|&id| {
            let s = &self.shapes[&id];
            (id, s.rows, &s.blocks)
        })
    }
    pub(super) fn load(&self, id: u32, start: usize, end: usize) -> Result<SwathGranule> {
        let s = &self.shapes[&id];
        let first = start.saturating_sub(1);
        let rows = end.saturating_add(1).min(s.rows) - first;
        let n = rows
            .checked_mul(s.cols)
            .ok_or_else(|| invalid("swath dimensions overflow"))?;
        let mut seen = Vec::new();
        seen.try_reserve_exact(n)
            .map_err(|_| invalid("invalid swath dimensions"))?;
        seen.resize(n, false);
        let mut g = SwathGranule {
            granule_id: s.priority,
            along_track: rows,
            across_track: s.cols,
            lons: vec![f64::NAN; n],
            lats: vec![f64::NAN; n],
            values: vec![f64::NAN; n],
            lon_bounds: s.bounds.then(|| vec![[f64::NAN; 4]; n]),
            lat_bounds: s.bounds.then(|| vec![[f64::NAN; 4]; n]),
            qa: Some(vec![f64::NAN; n]),
            qa_flags: Some(vec![None; n]),
            times_ms: Some(vec![None; n]),
            view_zenith: Some(vec![f64::NAN; n]),
            detector_rows: self.detector,
        };
        let mut input = BufReader::new(File::open(self.path((id, start / self.size)))?);
        let mut flag = [0];
        while input.read(&mut flag)? != 0 {
            let mut word = || -> Result<u64> {
                let mut bytes = [0; 8];
                input.read_exact(&mut bytes)?;
                Ok(u64::from_le_bytes(bytes))
            };
            let row = word()? as usize;
            let col = word()? as usize;
            let i = (row - first) * s.cols + col;
            if std::mem::replace(&mut seen[i], true) {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "duplicate swath pixel at granule {}, scanline {row}, pixel {col}",
                    s.source_id
                )));
            }
            g.lons[i] = f64::from_bits(word()?);
            g.lats[i] = f64::from_bits(word()?);
            g.values[i] = f64::from_bits(word()?);
            g.qa.as_mut().unwrap()[i] = f64::from_bits(word()?);
            g.view_zenith.as_mut().unwrap()[i] = f64::from_bits(word()?);
            g.times_ms.as_mut().unwrap()[i] = (flag[0] & 1 != 0).then_some(word()? as i64);
            g.qa_flags.as_mut().unwrap()[i] = (flag[0] & 2 != 0).then_some(word()?);
            if flag[0] & 4 != 0 {
                for corners in [&mut g.lon_bounds, &mut g.lat_bounds] {
                    for v in &mut corners.as_mut().unwrap()[i] {
                        *v = f64::from_bits(word()?);
                    }
                }
            }
        }
        Ok(g)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grid::GridKind;

    #[test]
    fn shuffled_blocks_load_only_one_halo_row_per_side_and_clean_up() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = SwathConfig::new(GridKind::H3, vec![5]);
        config.spill_directory = Some(dir.path().to_owned());
        config.block_scanlines = 3;
        let mut spool = SwathSpool::new(&config, Some(4)).unwrap();
        for col in 0..2 {
            for row in (0..60).rev() {
                spool
                    .push(
                        7,
                        SwathPixel {
                            row,
                            col,
                            lon: col as f64,
                            lat: row as f64,
                            val: row as f64,
                            lb: None,
                            latb: None,
                            qa: None,
                            qf: None,
                            time: None,
                            vz: None,
                        },
                    )
                    .unwrap();
            }
        }
        spool.flush().unwrap();
        let (key, _, _) = spool.layout().next().unwrap();
        let block = spool.load(key, 12, 15).unwrap();
        assert_eq!(block.along_track, 5);
        assert_eq!(
            block.values,
            [11., 11., 12., 12., 13., 13., 14., 14., 15., 15.]
        );
        let reader = spool.finish(config).unwrap();
        assert_eq!(dir.path().read_dir().unwrap().count(), 1);
        drop(reader);
        assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    }
}
