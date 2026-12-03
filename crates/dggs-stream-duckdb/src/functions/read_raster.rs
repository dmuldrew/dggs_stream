//! `read_raster(path, [resolution], grid := ..., kind := ...)`: one table function for
//! every grid and both kinds of raster, named and shaped like the Python `read_raster`.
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

/// Bind data of `read_raster`: the bind data of the scan the `kind` option chose.
pub enum ReadRasterBind {
    Continuous(ContinuousRasterBindData),
    Categorical(CategoricalRasterBindData),
}

/// Global scan state of `read_raster`.
pub enum ReadRasterGlobal {
    Continuous(ContinuousRasterGlobalData),
    Categorical(CategoricalRasterGlobalData),
}

/// Every named parameter of `read_raster` beyond the common raster parameters: the union
/// of the continuous and categorical parameters, plus `kind`.
pub(crate) fn read_raster_params() -> Vec<(&'static str, DuckDBType)> {
    let mut seen = HashSet::new();
    CONTINUOUS_PARAMS
        .iter()
        .chain(CATEGORICAL_PARAMS)
        .chain(&[("kind", DuckDBType::Varchar)])
        .copied()
        .filter(|(name, _)| seen.insert(*name))
        .collect()
}

/// `read_raster`: the continuous or categorical scan, chosen by `kind`.
pub(crate) struct ReadRasterTable;

impl RasterTable for ReadRasterTable {
    type Bind = ReadRasterBind;
    type Global = ReadRasterGlobal;

    const NAMES: &'static [&'static str] = &["read_raster"];
    const FUNCTION: &'static str = "read_raster";
    const MISSING_BIND_DATA: &'static str = "Missing bind data in read_raster init";

    unsafe fn register_named_parameters(tf: duckdb_table_function) {
        for (name, duckdb_type) in read_raster_params() {
            // SAFETY: `tf` is a live, unregistered table function (caller contract).
            unsafe { add_named_parameter(tf, name, duckdb_type) };
        }
    }

    unsafe fn bind(bind: &BindHelper, common: CommonRasterParams) -> Option<ReadRasterBind> {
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
                    ContinuousTable::bind(bind, common).map(ReadRasterBind::Continuous)
                }
                RasterKind::Categorical => {
                    CategoricalTable::bind(bind, common).map(ReadRasterBind::Categorical)
                }
            }
        }
    }

    fn common(bind: &ReadRasterBind) -> &CommonRasterParams {
        match bind {
            ReadRasterBind::Continuous(b) => ContinuousTable::common(b),
            ReadRasterBind::Categorical(b) => CategoricalTable::common(b),
        }
    }

    fn init(
        bind: &ReadRasterBind,
        mosaic: Arc<MosaicReader>,
        projected_columns: Vec<usize>,
        config: MultiResolutionConfig,
    ) -> Result<ReadRasterGlobal, String> {
        match bind {
            ReadRasterBind::Continuous(b) => {
                ContinuousTable::init(b, mosaic, projected_columns, config)
                    .map(ReadRasterGlobal::Continuous)
            }
            ReadRasterBind::Categorical(b) => {
                CategoricalTable::init(b, mosaic, projected_columns, config)
                    .map(ReadRasterGlobal::Categorical)
            }
        }
    }

    unsafe fn scan(global: &ReadRasterGlobal, ctx: &mut ScanContext<'_>) {
        // SAFETY: forwarded with the same contract.
        unsafe {
            match global {
                ReadRasterGlobal::Continuous(g) => ContinuousTable::scan(g, ctx),
                ReadRasterGlobal::Categorical(g) => CategoricalTable::scan(g, ctx),
            }
        }
    }
}
