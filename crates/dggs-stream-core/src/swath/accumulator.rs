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

/// Keep polygon candidates until all spills for a cell have merged. A later
/// sweep can win only part of an earlier footprint.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct Candidate {
    pub corners: [(f64, f64); 4],
    pub value: f64,
    pub weight: f64,
    pub sweep: (u32, u32),
    pub nadir: f64,
}

fn write_candidates(items: &[Candidate], out: &mut impl Write) -> io::Result<()> {
    out.write_all(&(items.len() as u64).to_le_bytes())?;
    for c in items {
        write_sweep_meta(c.sweep, c.nadir, out)?;
        for x in [c.value, c.weight]
            .into_iter()
            .chain(c.corners.iter().flat_map(|&(x, y)| [x, y]))
        {
            out.write_all(&x.to_le_bytes())?;
        }
    }
    Ok(())
}

fn read_candidates(input: &mut impl Read, limit: usize) -> io::Result<Vec<Candidate>> {
    let mut buf = [0; 8];
    input.read_exact(&mut buf)?;
    let n = u64::from_le_bytes(buf);
    if n > (limit / size_of::<Candidate>()) as u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "swath candidates exceed spill limit",
        ));
    }
    let mut items = Vec::with_capacity(n as usize);
    for _ in 0..n {
        let (sweep, nadir) = read_sweep_meta(input)?;
        let mut number = || -> io::Result<f64> {
            input.read_exact(&mut buf)?;
            Ok(f64::from_le_bytes(buf))
        };
        let value = number()?;
        let weight = number()?;
        let mut corners = [(0., 0.); 4];
        for xy in &mut corners {
            *xy = (number()?, number()?);
        }
        items.push(Candidate {
            corners,
            value,
            weight,
            sweep,
            nadir,
        });
    }
    Ok(items)
}

pub(super) fn resolve(
    mut items: Vec<Candidate>,
    rule: OverlapRule,
    grid: crate::grid::GridKind,
    cell: u64,
    mut add: impl FnMut(f64, f64),
) {
    use geo::{Area, BooleanOps, MultiPolygon, Polygon};
    use std::f64::consts::TAU;
    let priority =
        |a: &Candidate, b: &Candidate| compare_overlap(rule, a.sweep, a.nadir, b.sweep, b.nadir);
    items.sort_by(priority);
    if items.len() < 2 || priority(&items[0], items.last().unwrap()).is_eq() {
        for c in items {
            add(c.value, c.weight);
        }
        return;
    }
    // Use the same equal-area coordinates and pole closure as polygon_shares.
    let mut boundary = [(0., 0.); 10];
    let n = grid.boundary_lng_lat(cell, &mut boundary);
    let Some(ring) = crate::geometries::cell_ring(&boundary[..n]) else {
        return;
    };
    let left = ring.iter().map(|p| p.0).fold(f64::INFINITY, f64::min);
    let right = ring.iter().map(|p| p.0).fold(f64::NEG_INFINITY, f64::max);
    let whole = Polygon::new(ring.into(), vec![]);
    let mut remaining = MultiPolygon(vec![whole.clone()]);
    for group in items.chunk_by(|a, b| priority(a, b).is_eq()) {
        if remaining.0.is_empty() {
            break;
        }
        // Equal-priority pixels accumulate together, as in center mode.
        let mut claimed = Vec::new();
        for c in group {
            let mut pieces = Vec::new();
            for shift in [-TAU, 0., TAU] {
                let quad = c
                    .corners
                    .map(|(x, y)| (x.to_radians() + shift, y.to_radians().sin()));
                if quad.iter().all(|p| p.0 < left) || quad.iter().all(|p| p.0 > right) {
                    continue;
                }
                let poly = Polygon::new(quad.to_vec().into(), vec![]);
                pieces.extend(whole.intersection(&poly).0);
            }
            let clipped = MultiPolygon(pieces);
            let original = clipped.unsigned_area();
            if original > 0. {
                let visible = remaining.intersection(&clipped).unsigned_area();
                if visible > 0. {
                    add(c.value, c.weight * (visible / original).min(1.));
                }
                claimed.extend(clipped.0);
            }
        }
        if !claimed.is_empty() {
            remaining = remaining.difference(&geo::algorithm::bool_ops::unary_union(&claimed));
        }
    }
}

/// Continuous swath cell accumulator enforcing [`OverlapRule`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SwathContinuousAcc {
    pub inner: ContinuousAccumulator,
    pub(super) candidates: Vec<Candidate>,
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
            candidates: Vec::new(),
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
        self.candidates.extend_from_slice(&other.candidates);
        if other.inner.count == 0.0 {
            return;
        }
        if self.inner.count == 0.0 {
            self.inner = other.inner.clone();
            self.sweep_key = other.sweep_key;
            self.nadir_dist = other.nadir_dist;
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
            Ordering::Less => {
                self.inner = other.inner.clone();
                self.sweep_key = other.sweep_key;
                self.nadir_dist = other.nadir_dist;
            }
        }
    }

    fn heap_bytes(&self) -> usize {
        self.inner.heap_bytes() + self.candidates.capacity() * size_of::<Candidate>()
    }
}

impl SpillAccumulator for SwathContinuousAcc {
    fn write_state(&self, out: &mut impl Write) -> io::Result<()> {
        write_rule(self.rule, out)?;
        write_sweep_meta(self.sweep_key, self.nadir_dist, out)?;
        write_candidates(&self.candidates, out)?;
        self.inner.write_state(out)
    }

    fn read_state(input: &mut impl Read, limit: usize) -> io::Result<Self> {
        let rule = read_rule(input)?;
        let (sweep_key, nadir_dist) = read_sweep_meta(input)?;
        let candidates = read_candidates(input, limit)?;
        let inner = ContinuousAccumulator::read_state(input, limit)?;
        Ok(Self {
            inner,
            candidates,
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
    pub(super) candidates: Vec<Candidate>,
    pub rule: OverlapRule,
    pub sweep_key: (u32, u32),
    pub nadir_dist: f64,
}

impl SwathCategoricalAcc {
    pub fn empty(rule: OverlapRule) -> Self {
        Self {
            inner: CategoricalAccumulator::default(),
            candidates: Vec::new(),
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
        self.candidates.extend_from_slice(&other.candidates);
        if other.inner.total_count == 0.0 {
            return;
        }
        if self.inner.total_count == 0.0 {
            self.inner = other.inner.clone();
            self.sweep_key = other.sweep_key;
            self.nadir_dist = other.nadir_dist;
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
            Ordering::Less => {
                self.inner = other.inner.clone();
                self.sweep_key = other.sweep_key;
                self.nadir_dist = other.nadir_dist;
            }
        }
    }

    fn heap_bytes(&self) -> usize {
        self.inner.heap_bytes() + self.candidates.capacity() * size_of::<Candidate>()
    }
}

impl SpillAccumulator for SwathCategoricalAcc {
    fn write_state(&self, out: &mut impl Write) -> io::Result<()> {
        write_rule(self.rule, out)?;
        write_sweep_meta(self.sweep_key, self.nadir_dist, out)?;
        write_candidates(&self.candidates, out)?;
        self.inner.write_state(out)
    }

    fn read_state(input: &mut impl Read, limit: usize) -> io::Result<Self> {
        let rule = read_rule(input)?;
        let (sweep_key, nadir_dist) = read_sweep_meta(input)?;
        let candidates = read_candidates(input, limit)?;
        let inner = CategoricalAccumulator::read_state(input, limit)?;
        Ok(Self {
            inner,
            candidates,
            rule,
            sweep_key,
            nadir_dist,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::grid::GridKind;

    #[test]
    fn categorical_spill_preserves_partial_cutline_coverage() {
        let mut a = SwathCategoricalAcc::empty(OverlapRule::Cutline);
        let mut b = a.clone();
        let pixel = |x: f64, value: f64, nadir: f64| Candidate {
            corners: [(x, 37.75), (x + 0.01, 37.75), (x + 0.01, 37.76), (x, 37.76)],
            value,
            weight: 1.0,
            sweep: (0, 0),
            nadir,
        };
        a.candidates.push(pixel(-122.4, 1., 40.));
        b.candidates.push(pixel(-122.395, 2., 5.));
        let mut bytes = Vec::new();
        b.write_state(&mut bytes).unwrap();
        let restored = SwathCategoricalAcc::read_state(&mut bytes.as_slice(), 4096).unwrap();
        a.merge(&restored);
        let grid = GridKind::H3;
        let cell = grid.cell_at(37.755, -122.395, 2).unwrap();
        let mut weights = [0.; 2];
        resolve(a.candidates, a.rule, grid, cell, |v, w| {
            weights[v as usize - 1] += w
        });
        assert!((weights[0] - 0.5).abs() < 1e-6, "{weights:?}");
        assert!((weights[1] - 1.).abs() < 1e-6, "{weights:?}");
    }
}
