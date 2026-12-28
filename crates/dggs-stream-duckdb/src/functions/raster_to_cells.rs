//! `raster_to_cells(path, resolution := ..., grid := ..., kind := ...)`: one table function for
//! every grid and both kinds of raster, with the same name and options as the Python `raster_to_cells`.
//!
//! `kind := 'continuous'` (the default) runs the continuous scan, `'categorical'` the
//! categorical scan, and `'auto'` decides from the raster header
//! ([`dggs_stream_core::kind::infer_kind`]). The grid comes from `grid :=` (H3 by
//! default). The `{grid}_raster_{continuous,categorical}_aggregate` functions stay as
//! aliases with the grid and kind preset.

use std::collections::HashSet;
use std::sync::Arc;

use dggs_stream_core::kind::{
    check_options_for, RasterKind, CATEGORICAL_ONLY_OPTIONS, CONTINUOUS_ONLY_OPTIONS,
};

use crate::aggregator::multi_horizon::MultiResolutionConfig;
use crate::ffi::duckdb_c::*;
use crate::functions::bind_utils::{add_named_parameter, BindHelper, CommonRasterParams};
use crate::functions::categorical_table_function::{
    CategoricalRasterBindData, CategoricalRasterGlobalData, CategoricalTable, CATEGORICAL_PARAMS,
};
use crate::functions::raster_table::{RasterTable, ScanContext};
use crate::functions::table_function::{
    ContinuousRasterBindData, ContinuousRasterGlobalData, ContinuousTable, CONTINUOUS_PARAMS,
};
use crate::raster::mosaic::MosaicReader;

/// Bind data of `raster_to_cells`: the bind data of the scan the `kind` option chose.
pub enum RasterToCellsBind {
    Continuous(ContinuousRasterBindData),
    Categorical(CategoricalRasterBindData),
}

/// Global scan state of `raster_to_cells`.
pub enum RasterToCellsGlobal {
    Continuous(ContinuousRasterGlobalData),
    Categorical(CategoricalRasterGlobalData),
}

/// Every named parameter of `raster_to_cells` beyond the common raster parameters: the union
/// of the continuous and categorical parameters, plus `kind`.
pub(crate) fn raster_to_cells_params() -> Vec<(&'static str, duckdb_type)> {
    let mut seen = HashSet::new();
    CONTINUOUS_PARAMS
        .iter()
        .chain(CATEGORICAL_PARAMS)
        .chain(&[("kind", DuckDBType::Varchar)])
        .copied()
        .filter(|(name, _)| seen.insert(*name))
        .collect()
}

/// `raster_to_cells`: the continuous or categorical scan, chosen by `kind`.
pub(crate) struct RasterToCellsTable;

impl RasterTable for RasterToCellsTable {
    type Bind = RasterToCellsBind;
    type Global = RasterToCellsGlobal;

    const NAMES: &'static [&'static str] = &["raster_to_cells"];
    const FUNCTION: &'static str = "raster_to_cells";
    const MISSING_BIND_DATA: &'static str = "Missing bind data in raster_to_cells init";

    unsafe fn register_named_parameters(tf: duckdb_table_function) {
        for (name, duckdb_type) in raster_to_cells_params() {
            // SAFETY: `tf` is a live, unregistered table function (caller contract).
            unsafe { add_named_parameter(tf, name, duckdb_type) };
        }
    }

    unsafe fn bind(bind: &BindHelper, common: CommonRasterParams) -> Option<RasterToCellsBind> {
        let kind = bind.parse_kind(&common)?;
        let present = CONTINUOUS_ONLY_OPTIONS
            .iter()
            .chain(CATEGORICAL_ONLY_OPTIONS)
            .copied()
            .filter(|name| bind.get_owned_named_parameter(name).is_some());
        if let Err(e) = check_options_for(kind, present) {
            bind.set_error(&e.to_string());
            return None;
        }
        // SAFETY: forwarded with the same contract.
        unsafe {
            match kind {
                RasterKind::Continuous => {
                    ContinuousTable::bind(bind, common).map(RasterToCellsBind::Continuous)
                }
                RasterKind::Categorical => {
                    CategoricalTable::bind(bind, common).map(RasterToCellsBind::Categorical)
                }
            }
        }
    }

    fn common(bind: &RasterToCellsBind) -> &CommonRasterParams {
        match bind {
            RasterToCellsBind::Continuous(b) => ContinuousTable::common(b),
            RasterToCellsBind::Categorical(b) => CategoricalTable::common(b),
        }
    }

    fn init(
        bind: &RasterToCellsBind,
        mosaic: Arc<MosaicReader>,
        projected_columns: Vec<usize>,
        config: MultiResolutionConfig,
    ) -> Result<RasterToCellsGlobal, String> {
        match bind {
            RasterToCellsBind::Continuous(b) => {
                ContinuousTable::init(b, mosaic, projected_columns, config)
                    .map(RasterToCellsGlobal::Continuous)
            }
            RasterToCellsBind::Categorical(b) => {
                CategoricalTable::init(b, mosaic, projected_columns, config)
                    .map(RasterToCellsGlobal::Categorical)
            }
        }
    }

    unsafe fn scan(global: &RasterToCellsGlobal, ctx: &mut ScanContext<'_>) {
        // SAFETY: forwarded with the same contract.
        unsafe {
            match global {
                RasterToCellsGlobal::Continuous(g) => ContinuousTable::scan(g, ctx),
                RasterToCellsGlobal::Categorical(g) => CategoricalTable::scan(g, ctx),
            }
        }
    }
}
