//! PROJ-string tokenizing and the parameter checks shared by the fast paths.

/// Tokenize a PROJ string into key-value pairs.
pub(crate) fn tokenize_proj_string(src: &str) -> std::collections::HashMap<String, String> {
    let mut map = std::collections::HashMap::new();
    for token in src.split_whitespace() {
        let token = token.trim().trim_start_matches('+');
        if token.is_empty() {
            continue;
        }
        if let Some((k, v)) = token.split_once('=') {
            map.insert(k.trim().to_ascii_lowercase(), v.trim().to_ascii_lowercase());
        } else {
            map.insert(token.to_ascii_lowercase(), String::new());
        }
    }
    map
}

/// Keys every fast path tolerates because they carry no geometric meaning.
const NEUTRAL_KEYS: &[&str] = &["proj", "no_defs", "wktext", "type"];

/// True when every token in `tokens` is understood by a fast path that
/// accepts `keys` in addition to [`NEUTRAL_KEYS`]. Linear units must be
/// metres, any prime meridian Greenwich and any datum shift zero; everything
/// else (`+axis`, `+pm`, `+geoc`, `+lon_wrap`, `+over`, foot units, Helmert
/// shifts, ...) routes to proj4rs, which honours those parameters, rather
/// than being silently dropped.
pub(super) fn fast_path_accepts(
    tokens: &std::collections::HashMap<String, String>,
    keys: &[&str],
) -> bool {
    tokens.iter().all(|(k, v)| match k.as_str() {
        "towgs84" => is_all_zero_towgs84(v),
        "nadgrids" => v == "@null" || v.is_empty(),
        "units" => v == "m",
        "to_meter" => v.parse::<f64>().is_ok_and(|m| m == 1.0),
        "pm" => v == "greenwich" || v.parse::<f64>().is_ok_and(|d| d == 0.0),
        k => NEUTRAL_KEYS.contains(&k) || keys.contains(&k),
    })
}

/// Parse an optional numeric token; returns `Some(default)` when absent and
/// `None` when present but not a finite `f64`, so malformed numbers never
/// silently fall back to defaults on a fast path.
pub(super) fn parse_opt_f64(
    tokens: &std::collections::HashMap<String, String>,
    key: &str,
    default: f64,
) -> Option<f64> {
    match tokens.get(key) {
        Some(v) => v.parse::<f64>().ok().filter(|x| x.is_finite()),
        None => Some(default),
    }
}

/// Helper to check if a +towgs84 parameter list is effectively all-zero (e.g., "0,0,0" or "0,0,0,0,0,0,0").
pub(super) fn is_all_zero_towgs84(val: &str) -> bool {
    let mut count = 0;
    for part in val.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        match part.parse::<f64>() {
            Ok(num) => {
                if num != 0.0 {
                    return false;
                }
                count += 1;
            }
            Err(_) => return false,
        }
    }
    count > 0
}

/// proj4rs 0.1.10 ellipsoids defined by their semi-major and semi-minor axes,
/// as (name, a, b).
const MINOR_AXIS_ELLIPSOIDS: &[(&str, f64, f64)] = &[
    ("mod_airy", 6_377_340.189, 6_356_034.446),
    ("clrk66", 6_378_206.4, 6_356_583.8),
    ("new_intl", 6_378_157.5, 6_356_772.2),
    ("plessis", 6_376_523.0, 6_355_863.0),
    ("seasia", 6_378_155.0, 6_356_773.320_5),
    ("walbeck", 6_376_896.0, 6_355_834.846_7),
];

/// Restate an ellipsoid given by its minor axis (`+b=`, or a named ellipsoid
/// such as `clrk66` that proj4rs defines by one) as the exactly equivalent
/// inverse flattening `+rf=a/(a-b)`.
///
/// proj4rs 0.1.10 derives the flattening of such ellipsoids as `(a-b)/b`
/// instead of `(a-b)/a`. Its eccentricity is right, but projections that use
/// the flattening (transverse Mercator among them) are then off by metres:
/// 2.6 m at 1 degree north in a Clarke 1866 transverse Mercator. Definitions
/// with another shape parameter (`rf`, `f`, `es`, `e`), which take precedence
/// over `b` in proj4rs, and spheres are returned unchanged.
pub(crate) fn restate_minor_axis(definition: &str) -> String {
    let tokens = tokenize_proj_string(definition);
    if ["rf", "f", "es", "e", "r"]
        .iter()
        .any(|k| tokens.contains_key(*k))
    {
        return definition.to_owned();
    }
    let named = tokens.get("ellps").and_then(|name| {
        MINOR_AXIS_ELLIPSOIDS
            .iter()
            .find(|(n, ..)| n == name)
            .map(|&(_, a, b)| (a, b))
    });
    let number = |key: &str| tokens.get(key).and_then(|v| v.parse::<f64>().ok());
    let b = match (number("b"), named) {
        (Some(b), _) => b,
        (None, Some((_, b))) => b,
        (None, None) => return definition.to_owned(),
    };
    // proj4rs takes `a` from `+a`, else the named ellipsoid, else WGS84.
    let a = number("a")
        .or(named.map(|(a, _)| a))
        .or_else(|| (!tokens.contains_key("ellps")).then_some(6_378_137.0));
    let Some(a) = a else {
        return definition.to_owned();
    };
    if !(a.is_finite() && b.is_finite() && b > 0.0 && b < a) {
        return definition.to_owned();
    }
    let mut kept: Vec<String> = definition
        .split_whitespace()
        .filter(|t| {
            let key = t.trim_start_matches('+').split('=').next().unwrap_or("");
            !key.eq_ignore_ascii_case("b")
        })
        .map(str::to_owned)
        .collect();
    kept.push(format!("+rf={:?}", a / (a - b)));
    kept.join(" ")
}

#[cfg(test)]
mod tests {
    use super::restate_minor_axis;

    #[test]
    fn minor_axis_ellipsoids_become_exact_inverse_flattening() {
        let rf = |def: &str| -> f64 {
            let out = restate_minor_axis(def);
            out.split_whitespace()
                .find_map(|t| t.strip_prefix("+rf="))
                .unwrap_or_else(|| panic!("{out}"))
                .parse()
                .unwrap()
        };
        let clrk66 = 6_378_206.4 / (6_378_206.4 - 6_356_583.8);
        assert_eq!(rf("+proj=tmerc +ellps=clrk66"), clrk66);
        assert_eq!(rf("+proj=tmerc +a=6378206.4 +b=6356583.8"), clrk66);
        // `+a` overrides a named ellipsoid's major axis, as in proj4rs.
        assert_eq!(
            rf("+proj=tmerc +ellps=clrk66 +a=6378000"),
            6_378_000.0 / (6_378_000.0 - 6_356_583.8)
        );
        assert!(!restate_minor_axis("+proj=tmerc +a=6378206.4 +b=6356583.8").contains("+b="));
        for unchanged in [
            "+proj=tmerc +ellps=intl",
            "+proj=tmerc +ellps=clrk66 +rf=294.98",
            "+proj=tmerc +a=6378137 +b=6378137",
            "+proj=merc +ellps=sphere",
            "+proj=tmerc +R=6371000",
        ] {
            assert_eq!(restate_minor_axis(unchanged), unchanged);
        }
    }
}
