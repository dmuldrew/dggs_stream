//! Accumulator state for opt-in ground-area-weighted categorical statistics.

use std::io::{self, Read, Write};

use crate::aggregator::categorical::CategoricalAccumulator;
use crate::aggregator::exact::{is_valid_weight, ExactWeight, MAX_WEIGHT};
use crate::aggregator::multi_horizon::partial::PartialState;
use crate::aggregator::multi_horizon::sharded_map::AccumulatorMerge;
use crate::aggregator::multi_horizon::spill::SpillAccumulator;
use crate::error::{DggsStreamError, Result};

/// Pixel contribution count and retained ground area per class for one cell.
///
/// `pixel_count` is the sum of retained pixel fractions, as in
/// [`AreaAccumulator`](crate::aggregator::area_accumulator::AreaAccumulator). Each class
/// weight in [`class_areas`](Self::class_areas) is that class's retained area in square
/// metres, so class fractions are retained class area over retained total area. Pixel
/// counts and areas are exact sums ([`ExactWeight`]), independent of the order
/// contributions arrive in; contributions below
/// [`MIN_WEIGHT`](crate::aggregator::exact::MIN_WEIGHT) are negligible and are left out.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CategoricalAreaAccumulator {
    pixel_count: ExactWeight,
    class_areas: CategoricalAccumulator,
}

fn overflow() -> DggsStreamError {
    DggsStreamError::InvalidParameter(
        "invalid or overflowing area-weighted categorical contribution".into(),
    )
}

impl CategoricalAreaAccumulator {
    /// Add one pixel of class `class` with its total retained fraction in this cell and
    /// its full area in m². All samples of one pixel assigned to this cell must be
    /// combined first. Invalid inputs leave the state unchanged.
    pub fn update_pixel(&mut self, class: i64, pixel_fraction: f64, area_m2: f64) -> Result<()> {
        self.update_overlap(class, pixel_fraction, pixel_fraction * area_m2)
    }

    /// Add the measured ground area of one pixel-cell intersection.
    pub(crate) fn update_overlap(
        &mut self,
        class: i64,
        pixel_fraction: f64,
        area: f64,
    ) -> Result<()> {
        if !pixel_fraction.is_finite()
            || !(0.0 < pixel_fraction && pixel_fraction <= 1.0)
            || !area.is_finite()
            || area <= 0.0
            || area > MAX_WEIGHT
        {
            return Err(overflow());
        }
        // Negligible areas are left out here and from the covered area alike
        // (`ExactWeight::from_weight_or_zero`).
        if !is_valid_weight(area) {
            return Ok(());
        }
        // A class weight never exceeds the total, so checking the total suffices.
        let exact_area = ExactWeight::from_weight(area);
        let pixels = self
            .pixel_count
            .checked_add(ExactWeight::from_weight_or_zero(pixel_fraction));
        let retained = self.class_areas.exact_total().checked_add(exact_area);
        let (Some(pixels), Some(_)) = (pixels, retained) else {
            return Err(overflow());
        };
        self.pixel_count = pixels;
        self.class_areas.update_exact(class, exact_area);
        Ok(())
    }

    /// Sum of retained pixel fractions.
    pub fn pixel_count(&self) -> f64 {
        self.pixel_count.to_f64()
    }

    /// The exact sum of retained pixel fractions.
    pub fn exact_pixel_count(&self) -> ExactWeight {
        self.pixel_count
    }

    /// The exact retained area in square metres.
    pub fn exact_retained_area_m2(&self) -> ExactWeight {
        self.class_areas.exact_total()
    }

    /// Retained ground area in square metres, over all classes.
    pub fn retained_area_m2(&self) -> f64 {
        self.class_areas.total_count
    }

    /// Retained area per class in square metres (`total_count` is the retained area).
    pub fn class_areas(&self) -> &CategoricalAccumulator {
        &self.class_areas
    }

    /// The class with the most retained area, its area in m² and its share of the
    /// retained area (ties resolve to the lowest class, as in
    /// [`CategoricalAccumulator::majority`]).
    pub fn majority(&self) -> (i64, f64, f64) {
        self.class_areas.majority()
    }

    /// Whether every statistic is finite. Exact sums are always finite, so this holds;
    /// it is kept for symmetry with [`AreaAccumulator::is_finite`](crate::aggregator::area_accumulator::AreaAccumulator::is_finite).
    pub fn is_finite(&self) -> bool {
        true
    }

    /// Merge a disjoint contribution state into this state. Exact sums make the
    /// retained area independent of merge order, so a fully valid cell's retained area
    /// equals its covered area exactly.
    pub fn merge(&mut self, other: &Self) {
        self.pixel_count.add_assign(other.pixel_count);
        self.class_areas.merge(&other.class_areas);
    }
}

impl AccumulatorMerge for CategoricalAreaAccumulator {
    fn merge(&mut self, other: &Self) {
        CategoricalAreaAccumulator::merge(self, other);
    }

    fn heap_bytes(&self) -> usize {
        AccumulatorMerge::heap_bytes(&self.class_areas)
    }
}

impl SpillAccumulator for CategoricalAreaAccumulator {
    fn write_state(&self, out: &mut impl Write) -> io::Result<()> {
        out.write_all(&self.pixel_count.to_le_bytes())?;
        self.class_areas.write_state(out)
    }

    fn read_state(input: &mut impl Read, limit: usize) -> io::Result<Self> {
        let mut bytes = [0u8; crate::aggregator::exact::ENCODED_BYTES];
        input.read_exact(&mut bytes)?;
        let pixel_count = ExactWeight::from_le_bytes(bytes);
        let class_areas = CategoricalAccumulator::read_state(input, limit)?;
        if pixel_count.is_zero() != class_areas.exact_total().is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "inconsistent categorical area state",
            ));
        }
        let acc = Self {
            pixel_count,
            class_areas,
        };
        if acc.memory_bytes() > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "categorical area state exceeds budget",
            ));
        }
        Ok(acc)
    }
}

impl PartialState for CategoricalAreaAccumulator {
    const KIND: u8 = 4;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregator::area_accumulator::AreaAccumulator;
    use crate::aggregator::multi_horizon::partial::{decode_partial_state, encode_partial_state};
    use crate::raster::ground_area::wgs84_rectangle_area;

    #[test]
    fn class_areas_keep_pixel_count_separate_and_survive_merge_and_partial_state() {
        let equator = wgs84_rectangle_area(0.0, 0.0, 1.0, 1.0).unwrap();
        let north = wgs84_rectangle_area(0.0, 59.0, 1.0, 60.0).unwrap();
        let mut a = CategoricalAreaAccumulator::default();
        let mut b = CategoricalAreaAccumulator::default();
        // Two northern pixels of class 7 outnumber one equatorial pixel of class 3,
        // but cover less ground.
        a.update_pixel(3, 1.0, equator).unwrap();
        b.update_pixel(7, 1.0, north).unwrap();
        b.update_pixel(7, 0.5, north).unwrap();
        let b: CategoricalAreaAccumulator =
            decode_partial_state(&encode_partial_state(&b), 1 << 20).unwrap();
        a.merge(&b);
        let total = equator + 1.5 * north;
        assert_eq!(a.pixel_count(), 2.5);
        assert!((a.retained_area_m2() - total).abs() < 1e-3);
        let (class, area, fraction) = a.majority();
        assert_eq!(class, 3);
        assert_eq!(area, equator);
        assert!((fraction - equator / total).abs() < 1e-12);
        assert!(a.is_finite());
        let back: CategoricalAreaAccumulator =
            decode_partial_state(&encode_partial_state(&a), 1 << 20).unwrap();
        assert_eq!(back, a);
        // A continuous ground-area state is a different kind.
        let continuous = encode_partial_state(&AreaAccumulator::default());
        assert!(decode_partial_state::<CategoricalAreaAccumulator>(&continuous, 1 << 20).is_err());
    }

    #[test]
    fn invalid_contributions_do_not_mutate_state() {
        let mut acc = CategoricalAreaAccumulator::default();
        acc.update_pixel(1, 0.5, 4.0).unwrap();
        let before = acc.clone();
        for (fraction, area) in [
            (0.0, 1.0),
            (1.1, 1.0),
            (f64::NAN, 1.0),
            (1.0, f64::INFINITY),
            (1.0, 0.0),
            (1.0, f64::MAX),
        ] {
            assert!(acc.update_pixel(1, fraction, area).is_err());
            assert_eq!(acc, before);
        }
        // Totals hold up to 2^64 exactly: four of the largest areas overflow.
        let mut big = CategoricalAreaAccumulator::default();
        for class in 1..=3 {
            big.update_pixel(class, 1.0, MAX_WEIGHT).unwrap();
        }
        let before = big.clone();
        assert!(big.update_pixel(4, 1.0, MAX_WEIGHT).is_err());
        assert_eq!(big, before);
    }

    #[test]
    fn inconsistent_states_are_rejected() {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&1.0f64.to_le_bytes());
        CategoricalAccumulator::default()
            .write_state(&mut bytes)
            .unwrap();
        assert!(CategoricalAreaAccumulator::read_state(&mut bytes.as_slice(), 1 << 20).is_err());
    }
}
