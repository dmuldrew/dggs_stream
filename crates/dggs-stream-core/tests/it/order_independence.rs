//! Weight sums (counts, quantile bins, class weights) are exact, so they do not depend
//! on the order observations arrive in, how they are grouped into merges, or whether
//! a partial state was serialized on the way.

use dggs_stream_core::aggregator::accumulator::ContinuousAccumulator;
use dggs_stream_core::aggregator::categorical::CategoricalAccumulator;
use dggs_stream_core::aggregator::exact::ExactWeight;
use dggs_stream_core::aggregator::multi_horizon::{decode_partial_state, encode_partial_state};

/// A small deterministic generator, so failures reproduce.
struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i + 1));
        }
    }
}

/// Observations `(value, class, weight)` with fractional weights over a wide range.
fn observations(rng: &mut XorShift, n: usize) -> Vec<(f64, i64, f64)> {
    (0..n)
        .map(|_| {
            let weight = match rng.below(4) {
                0 => 0.1,
                1 => rng.unit() + 1e-9,
                2 => rng.unit() * 1e-6 + 1e-12,
                _ => (rng.unit() * 1e3).round() / 7.0 + 0.3,
            };
            (
                (rng.unit() * 100.0).round() - 50.0,
                rng.below(9) as i64,
                weight,
            )
        })
        .collect()
}

/// Accumulate `obs` in a shuffled order, split into a random number of groups that
/// merge in a random order, every group sent through a partial-state round trip.
fn grouped(
    rng: &mut XorShift,
    obs: &[(f64, i64, f64)],
) -> (ContinuousAccumulator, CategoricalAccumulator) {
    let mut obs = obs.to_vec();
    rng.shuffle(&mut obs);
    let groups = 1 + rng.below(12);
    let mut parts: Vec<(ContinuousAccumulator, CategoricalAccumulator)> = (0..groups)
        .map(|_| {
            (
                ContinuousAccumulator::with_quantiles(),
                CategoricalAccumulator::new(),
            )
        })
        .collect();
    for (value, class, weight) in obs {
        let (c, k) = &mut parts[rng.below(groups)];
        c.update_weighted(value, weight);
        k.update_weighted(class, weight);
    }
    rng.shuffle(&mut parts);
    let mut continuous = ContinuousAccumulator::with_quantiles();
    let mut categorical = CategoricalAccumulator::new();
    for (c, k) in parts {
        let c: ContinuousAccumulator =
            decode_partial_state(&encode_partial_state(&c), 1 << 24).unwrap();
        let k: CategoricalAccumulator =
            decode_partial_state(&encode_partial_state(&k), 1 << 24).unwrap();
        continuous.merge(&c);
        categorical.merge(&k);
    }
    (continuous, categorical)
}

#[test]
fn weight_sums_do_not_depend_on_order_grouping_or_serialization() {
    let mut rng = XorShift(0x9e37_79b9_7f4a_7c15);
    for n in [1usize, 7, 100, 1000] {
        let obs = observations(&mut rng, n);
        let (reference, reference_classes) = grouped(&mut rng, &obs);
        let quantiles = [0.0, 0.1, 0.25, 0.5, 0.75, 0.9, 1.0];
        let reference_q: Vec<u64> = quantiles
            .iter()
            .map(|&q| reference.quantile(q).to_bits())
            .collect();
        for _ in 0..20 {
            let (c, k) = grouped(&mut rng, &obs);
            assert_eq!(c.exact_weight(), reference.exact_weight(), "n = {n}");
            assert_eq!(c.count.to_bits(), reference.count.to_bits(), "n = {n}");
            assert_eq!((c.min, c.max), (reference.min, reference.max));
            let q: Vec<u64> = quantiles.iter().map(|&q| c.quantile(q).to_bits()).collect();
            assert_eq!(q, reference_q, "n = {n}");
            assert_eq!(k, reference_classes, "n = {n}");
            assert_eq!(
                k.total_count.to_bits(),
                reference_classes.total_count.to_bits()
            );
            for class in 0..9 {
                assert_eq!(
                    k.get_class_count(class).to_bits(),
                    reference_classes.get_class_count(class).to_bits()
                );
            }
        }
    }
}

#[test]
fn a_count_on_a_min_count_boundary_does_not_depend_on_order() {
    // Ten weights of 0.1 add to 0.9999999999999999 in f64 one at a time, but to
    // 1.0000000000000000555 (the f64 0.1 is slightly above a tenth) exactly. The exact
    // sum rounds to 1.0, so `min_count = 1` keeps the cell whatever the order.
    let sequential = (0..10).fold(0.0, |sum, _| sum + 0.1);
    assert!(sequential < 1.0);
    let mut acc = ContinuousAccumulator::default();
    for _ in 0..10 {
        acc.update_weighted(3.0, 0.1);
    }
    assert_eq!(acc.count, 1.0);
    let mut halves = [
        ContinuousAccumulator::default(),
        ContinuousAccumulator::default(),
    ];
    for i in 0..10 {
        halves[i % 3 / 2].update_weighted(3.0, 0.1);
    }
    let mut merged = halves[1].clone();
    merged.merge(&halves[0]);
    assert_eq!(merged.count, 1.0);
    assert_eq!(merged.exact_weight(), acc.exact_weight());
    assert_eq!(merged.mean(), 3.0);
}

#[test]
fn categorical_class_weights_are_exact_sums() {
    let mut acc = CategoricalAccumulator::new();
    for _ in 0..10 {
        acc.update_weighted(4, 0.1);
    }
    for _ in 0..3 {
        acc.update_weighted(5, 1.0 / 3.0);
    }
    assert_eq!(acc.get_class_count(4), 1.0);
    // Three thirds: the exact sum of three f64 values just below 1/3 rounds to 1.
    assert_eq!(acc.get_class_count(5), 1.0);
    assert_eq!(acc.total_count, 2.0);
    assert_eq!(
        acc.exact_total(),
        acc.get_class_weight(4)
            .saturating_add(acc.get_class_weight(5))
    );
    assert_eq!(acc.get_class_weight(6), ExactWeight::ZERO);
}
