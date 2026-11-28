use dggs_stream_core::aggregator::multi_horizon::QuantileTarget;
use dggs_stream_core::columnar::{
    categorical_long_output_columns, categorical_wide_output_columns, continuous_output_columns,
    ColumnSchema, OutputColumn,
};
use dggs_stream_core::grid::GridKind;

#[test]
fn output_descriptors_define_schema_order_and_aliases() {
    let quantiles = vec![QuantileTarget::Percentile(0.5, "p50".into())];
    let continuous = continuous_output_columns(GridKind::H3, &quantiles);
    let schema = ColumnSchema::continuous_for(GridKind::H3, &quantiles);
    assert_eq!(continuous.len(), schema.fields.len());
    for (column, field) in continuous.iter().zip(&schema.fields) {
        assert_eq!(column.field, *field);
    }
    assert_eq!(continuous[10].role, OutputColumn::Quantile(0));

    let wide = categorical_wide_output_columns(GridKind::H3);
    let entropy = wide[schema_index(&wide, "shannon_entropy")].role;
    assert_eq!(entropy, OutputColumn::Entropy);
    assert_eq!(wide[schema_index(&wide, "entropy")].role, entropy);
    let classes = wide[schema_index(&wide, "unique_classes")].role;
    assert_eq!(classes, OutputColumn::DistinctClassCount);
    assert_eq!(wide[schema_index(&wide, "distinct_classes")].role, classes);

    let long = categorical_long_output_columns(GridKind::H3);
    assert_eq!(
        long[schema_index(&long, "count")].role,
        OutputColumn::CategoryCount
    );
}

fn schema_index(columns: &[dggs_stream_core::columnar::OutputColumnSpec], name: &str) -> usize {
    columns.iter().position(|c| c.field.name == name).unwrap()
}
