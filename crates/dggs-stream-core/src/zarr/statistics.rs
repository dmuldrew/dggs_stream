//! Projection for continuous time series. Only requested statistics are serialized.
use super::scan::LongContRow;
use crate::aggregator::multi_horizon::QuantileTarget;
use crate::aggregator::output_policy::OutputPolicy;
use crate::columnar::{ArrowDataType, ColumnArray, ColumnField};
use crate::error::{DggsStreamError, Result};

#[derive(Clone, Debug, PartialEq)]
pub(super) enum Statistic {
    Count,
    Sum,
    Mean,
    Coverage,
    Min,
    Max,
    Variance,
    Stddev,
    Rms,
    Quantile(QuantileTarget),
}

impl Statistic {
    pub(super) fn parse(name: &str) -> Result<Self> {
        Ok(match name {
            "count" => Self::Count,
            "sum" => Self::Sum,
            "mean" => Self::Mean,
            "coverage" => Self::Coverage,
            "min" => Self::Min,
            "max" => Self::Max,
            "variance" => Self::Variance,
            "stddev" => Self::Stddev,
            "rms" => Self::Rms,
            "median" | "iqr" => Self::Quantile(QuantileTarget::parse_list(name)?.remove(0)),
            s if s.starts_with('p')
                && s[1..]
                    .bytes()
                    .all(|c| c.is_ascii_digit() || c == b'.' || c == b'_') =>
            {
                Self::Quantile(QuantileTarget::parse_list(name)?.remove(0))
            }
            _ => {
                return Err(DggsStreamError::InvalidParameter(format!(
                    "unknown Zarr statistic '{name}'"
                )))
            }
        })
    }

    pub(super) fn basic(&self) -> bool {
        matches!(
            self,
            Self::Count | Self::Sum | Self::Mean | Self::Min | Self::Max | Self::Coverage
        )
    }

    /// Whether merging a cell's children gives its exact value. A pixel split between
    /// children counts once per child in the sample variance, so that one does not.
    pub(super) fn rolls_up(&self) -> bool {
        self.basic() || matches!(self, Self::Rms)
    }

    /// Whether the statistic keeps its meaning when cells are weighed by area, not pixels.
    pub(super) fn rolls_up_by_area(&self) -> bool {
        self.rolls_up() && !matches!(self, Self::Count | Self::Sum)
    }

    pub(super) fn field(&self, name: &str, policy: &OutputPolicy) -> ColumnField {
        let nullable = match self {
            Self::Count | Self::Sum | Self::Coverage => false,
            Self::Mean | Self::Min | Self::Max => {
                policy.emits_nodata() && policy.nodata_stat().is_none()
            }
            _ => true,
        };
        ColumnField::new(name, ArrowDataType::Float64, nullable)
    }

    /// The statistic's column over `n` rows.
    pub(super) fn column<'a>(
        &self,
        n: usize,
        rows: impl Iterator<Item = &'a LongContRow>,
        policy: &OutputPolicy,
    ) -> ColumnArray {
        let mut values = Vec::with_capacity(n);
        let mut validity = None;
        for row in rows {
            let a = &row.acc;
            let val = match self {
                Self::Count => Some(a.count),
                Self::Sum => Some(policy.round(a.sum)),
                Self::Coverage => Some(policy.round(if row.covered > 0.0 {
                    (a.count / row.covered).clamp(0., 1.)
                } else {
                    0.
                })),
                Self::Variance | Self::Stddev if a.count == 0.0 => None,
                _ if a.count == 0.0 => policy.nodata_stat(),
                Self::Mean => Some(policy.round(a.mean())),
                Self::Min => Some(policy.round(a.min)),
                Self::Max => Some(policy.round(a.max)),
                Self::Variance => policy.derived(a.count, a.variance()),
                Self::Stddev => policy.derived(a.count, a.stddev()),
                Self::Rms => {
                    policy.derived(a.count, a.mean().hypot((a.m2.max(0.) / a.count).sqrt()))
                }
                Self::Quantile(QuantileTarget::Percentile(q, _)) => {
                    policy.derived(a.count, a.quantile(*q))
                }
                Self::Quantile(QuantileTarget::Iqr(_)) => policy.derived(a.count, a.iqr()),
            };
            if val.is_none() {
                validity.get_or_insert_with(|| vec![true; n])[values.len()] = false;
            }
            values.push(val.unwrap_or_default());
        }
        ColumnArray::Float64 { values, validity }
    }
}
