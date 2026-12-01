//! Environment variables under the project's `DGGS_STREAM_` prefix.

/// Prefix of every project-specific environment variable the engine reads.
pub const PREFIX: &str = "DGGS_STREAM_";

/// Look up exactly the requested name. Lets callers inject a lookup for tests.
pub fn var_with<F>(name: &str, lookup: F) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
}

/// Value of the requested environment variable, or `None` if unset or not Unicode.
pub fn var(name: &str) -> Option<String> {
    var_with(name, |n| std::env::var(n).ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_name_only() {
        let both = |n: &str| match n {
            "DGGS_STREAM_X" => Some("new".to_owned()),
            "RASTER_H3_X" => Some("old".to_owned()),
            _ => None,
        };
        assert_eq!(var_with("DGGS_STREAM_X", both).as_deref(), Some("new"));
        let legacy_only = |n: &str| (n == "RASTER_H3_X").then(|| "old".to_owned());
        assert_eq!(var_with("DGGS_STREAM_X", legacy_only), None);
        assert_eq!(var_with("DGGS_STREAM_X", |_| None), None);
        assert_eq!(
            var_with("AWS_SESSION_TOKEN", |n| Some(n.to_owned())).as_deref(),
            Some("AWS_SESSION_TOKEN")
        );
    }
}
