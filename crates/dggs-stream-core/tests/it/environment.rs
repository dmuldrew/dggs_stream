use dggs_stream_core::env::var_with;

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
