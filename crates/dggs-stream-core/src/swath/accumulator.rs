//! Overlap-aware (`Average`, `First`, `Cutline`) continuous and categorical accumulators
//! implementing `AccumulatorMerge` and `SpillAccumulator` for `CellStore`.

use std::cmp::Ordering;
use std::io::{self, Read, Write};

use crate::aggregator::accumulator::ContinuousAccumulator;
use crate::aggregator::categorical::CategoricalAccumulator;
use crate::aggregator::multi_horizon::sharded_map::AccumulatorMerge;
use crate::aggregator::multi_horizon::spill::SpillAccumulator;
use crate::raster::mosaic::OverlapRule;

fn write_rule(rule: OverlapRule, out: &mut impl Write) -> io::Result<()> {
    let tag: u8 = match rule {
        OverlapRule::Average => 0,
        OverlapRule::First => 1,
        OverlapRule::Cutline => 2,
    };
    out.write_all(&[tag])
}

fn read_rule(input: &mut impl Read) -> io::Result<OverlapRule> {
    let mut b = [0u8; 1];
    input.read_exact(&mut b)?;
    match b[0] {
        0 => Ok(OverlapRule::Average),
        1 => Ok(OverlapRule::First),
        2 => Ok(OverlapRule::Cutline),
        other => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid swath overlap rule tag {other}"),
        )),
    }
}

fn write_sweep_meta(
    sweep_key: (u32, u32),
    nadir_dist: f64,
    out: &mut impl Write,
) -> io::Result<()> {
    out.write_all(&sweep_key.0.to_le_bytes())?;
    out.write_all(&sweep_key.1.to_le_bytes())?;
    out.write_all(&nadir_dist.to_le_bytes())?;
    Ok(())
}

fn read_sweep_meta(input: &mut impl Read) -> io::Result<((u32, u32), f64)> {
    let mut u4 = [0u8; 4];
    input.read_exact(&mut u4)?;
    let g = u32::from_le_bytes(u4);
    input.read_exact(&mut u4)?;
    let s = u32::from_le_bytes(u4);
    let mut f8 = [0u8; 8];
    input.read_exact(&mut f8)?;
    let nadir = f64::from_le_bytes(f8);
    Ok(((g, s), nadir))
}

/// Compare two `(sweep_key, nadir_dist)` contenders under `rule` (`Less` = left wins).
#[inline]
fn compare_overlap(
    rule: OverlapRule,
    a_sweep: (u32, u32),
    a_nadir: f64,
    b_sweep: (u32, u32),
    b_nadir: f64,
) -> Ordering {
    match rule {
        OverlapRule::Average => Ordering::Equal,
        OverlapRule::First => a_sweep.cmp(&b_sweep),
        OverlapRule::Cutline => a_nadir
            .total_cmp(&b_nadir)
            .then_with(|| a_sweep.cmp(&b_sweep)),
    }
}

/// Continuous swath cell accumulator enforcing [`OverlapRule`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SwathContinuousAcc {
    pub inner: ContinuousAccumulator,
    pub rule: OverlapRule,
    pub sweep_key: (u32, u32),
    pub nadir_dist: f64,
}

impl SwathContinuousAcc {
    pub fn empty(rule: OverlapRule, with_quantiles: bool) -> Self {
        Self {
            inner: if with_quantiles {
                ContinuousAccumulator::with_quantiles()
            } else {
                ContinuousAccumulator::default()
            },
            rule,
            sweep_key: (u32::MAX, u32::MAX),
            nadir_dist: f64::INFINITY,
        }
    }

    #[inline]
    pub fn add(
        &mut self,
        val: f64,
        weight: f64,
        sweep_key: (u32, u32),
        nadir_dist: f64,
        with_quantiles: bool,
    ) {
        if self.inner.count == 0.0 {
            self.sweep_key = sweep_key;
            self.nadir_dist = nadir_dist;
            self.inner.update_weighted(val, weight);
            return;
        }
        match compare_overlap(
            self.rule,
            sweep_key,
            nadir_dist,
            self.sweep_key,
            self.nadir_dist,
        ) {
            Ordering::Greater => {}
            Ordering::Equal => {
                self.inner.update_weighted(val, weight);
            }
            Ordering::Less => {
                self.inner = if with_quantiles {
                    ContinuousAccumulator::with_quantiles()
                } else {
                    ContinuousAccumulator::default()
                };
                self.sweep_key = sweep_key;
                self.nadir_dist = nadir_dist;
                self.inner.update_weighted(val, weight);
            }
        }
    }
}

impl AccumulatorMerge for SwathContinuousAcc {
    fn merge(&mut self, other: &Self) {
        if other.inner.count == 0.0 {
            return;
        }
        if self.inner.count == 0.0 {
            *self = other.clone();
            return;
        }
        match compare_overlap(
            self.rule,
            other.sweep_key,
            other.nadir_dist,
            self.sweep_key,
            self.nadir_dist,
        ) {
            Ordering::Greater => {}
            Ordering::Equal => self.inner.merge(&other.inner),
            Ordering::Less => *self = other.clone(),
        }
    }

    fn heap_bytes(&self) -> usize {
        self.inner.heap_bytes()
    }
}

impl SpillAccumulator for SwathContinuousAcc {
    fn write_state(&self, out: &mut impl Write) -> io::Result<()> {
        write_rule(self.rule, out)?;
        write_sweep_meta(self.sweep_key, self.nadir_dist, out)?;
        self.inner.write_state(out)
    }

    fn read_state(input: &mut impl Read, limit: usize) -> io::Result<Self> {
        let rule = read_rule(input)?;
        let (sweep_key, nadir_dist) = read_sweep_meta(input)?;
        let inner = ContinuousAccumulator::read_state(input, limit)?;
        Ok(Self {
            inner,
            rule,
            sweep_key,
            nadir_dist,
        })
    }
}

/// Categorical swath cell accumulator enforcing [`OverlapRule`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SwathCategoricalAcc {
    pub inner: CategoricalAccumulator,
    pub rule: OverlapRule,
    pub sweep_key: (u32, u32),
    pub nadir_dist: f64,
}

impl SwathCategoricalAcc {
    pub fn empty(rule: OverlapRule) -> Self {
        Self {
            inner: CategoricalAccumulator::default(),
            rule,
            sweep_key: (u32::MAX, u32::MAX),
            nadir_dist: f64::INFINITY,
        }
    }

    #[inline]
    pub fn add(&mut self, class_id: i64, weight: f64, sweep_key: (u32, u32), nadir_dist: f64) {
        if self.inner.total_count == 0.0 {
            self.sweep_key = sweep_key;
            self.nadir_dist = nadir_dist;
            self.inner.update_weighted(class_id, weight);
            return;
        }
        match compare_overlap(
            self.rule,
            sweep_key,
            nadir_dist,
            self.sweep_key,
            self.nadir_dist,
        ) {
            Ordering::Greater => {}
            Ordering::Equal => {
                self.inner.update_weighted(class_id, weight);
            }
            Ordering::Less => {
                self.inner = CategoricalAccumulator::default();
                self.sweep_key = sweep_key;
                self.nadir_dist = nadir_dist;
                self.inner.update_weighted(class_id, weight);
            }
        }
    }
}

impl AccumulatorMerge for SwathCategoricalAcc {
    fn merge(&mut self, other: &Self) {
        if other.inner.total_count == 0.0 {
            return;
        }
        if self.inner.total_count == 0.0 {
            *self = other.clone();
            return;
        }
        match compare_overlap(
            self.rule,
            other.sweep_key,
            other.nadir_dist,
            self.sweep_key,
            self.nadir_dist,
        ) {
            Ordering::Greater => {}
            Ordering::Equal => self.inner.merge(&other.inner),
            Ordering::Less => *self = other.clone(),
        }
    }

    fn heap_bytes(&self) -> usize {
        self.inner.heap_bytes()
    }
}

impl SpillAccumulator for SwathCategoricalAcc {
    fn write_state(&self, out: &mut impl Write) -> io::Result<()> {
        write_rule(self.rule, out)?;
        write_sweep_meta(self.sweep_key, self.nadir_dist, out)?;
        self.inner.write_state(out)
    }

    fn read_state(input: &mut impl Read, limit: usize) -> io::Result<Self> {
        let rule = read_rule(input)?;
        let (sweep_key, nadir_dist) = read_sweep_meta(input)?;
        let inner = CategoricalAccumulator::read_state(input, limit)?;
        Ok(Self {
            inner,
            rule,
            sweep_key,
            nadir_dist,
        })
    }
}
