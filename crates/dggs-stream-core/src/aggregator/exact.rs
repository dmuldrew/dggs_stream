//! Order-independent sums of observation weights.
//!
//! Floating-point addition is not associative, so a sum of fractional weights depends on
//! the order the weights were added in: a spill, a partitioned scan or a different thread
//! schedule can change it in the last bit. That is harmless for a mean, but not where a
//! weight sum decides something discrete: a cell exactly at `min_count`, a quantile rank
//! exactly on a sketch bin's boundary, or a cell's valid area against its covered area.
//!
//! [`ExactWeight`] holds a weight sum as a 192-bit fixed-point number with 64 integer and
//! [`FRACTION_BITS`] fractional bits. Every weight in [[`MIN_EXACT_WEIGHT`],
//! [`MAX_WEIGHT`]] is a multiple of 2^-128 below 2^64, so it is held exactly; smaller
//! weights down to [`MIN_WEIGHT`] (such as a point's share of a spread) are rounded once,
//! to the nearest multiple of 2^-128. Sums are integer additions, exact and independent
//! of order, and [`ExactWeight::to_f64`] rounds the total once, to the nearest `f64`.
//!
//! Accumulators treat a weight outside [[`MIN_WEIGHT`], [`MAX_WEIGHT`]] like a non-finite
//! weight and skip the observation. A total saturates at 2^64 (about 1.8e19).

use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

/// Fractional bits of the fixed-point representation.
pub const FRACTION_BITS: u32 = 128;

/// Bytes of [`ExactWeight::to_le_bytes`].
pub const ENCODED_BYTES: usize = 24;

/// Smallest weight held exactly, `2^-75` (about 2.6e-23): the smallest power of two
/// whose `f64` multiples are all multiples of 2^-128. Point weights must reach it.
pub const MIN_EXACT_WEIGHT: f64 = 1.0 / 37_778_931_862_957_161_709_568.0;

/// Smallest weight an accumulator accepts, `2^-128` (about 2.9e-39), one unit of the
/// representation. Weights below [`MIN_EXACT_WEIGHT`] are rounded to a multiple of it.
pub const MIN_WEIGHT: f64 = MIN_EXACT_WEIGHT / 9_007_199_254_740_992.0;

/// Largest weight an accumulator accepts, `2^62` (about 4.6e18).
pub const MAX_WEIGHT: f64 = 4_611_686_018_427_387_904.0;

/// `2^64`: totals must stay below it.
const INTEGER_LIMIT: f64 = 18_446_744_073_709_551_616.0;

/// Whether `weight` is a weight accumulators accept: finite and in
/// [[`MIN_WEIGHT`], [`MAX_WEIGHT`]].
#[inline(always)]
pub fn is_valid_weight(weight: f64) -> bool {
    (MIN_WEIGHT..=MAX_WEIGHT).contains(&weight)
}

/// `2^e` for `-1022 <= e <= 1023`.
#[inline(always)]
fn pow2(e: i32) -> f64 {
    f64::from_bits(((1023 + e) as u64) << 52)
}

/// A non-negative weight sum, exact and independent of the order of its terms.
///
/// Three 64-bit limbs: `hi` is the integer part, `mid` and `lo` the fraction.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExactWeight {
    lo: u64,
    mid: u64,
    hi: u64,
}

impl ExactWeight {
    /// The empty sum.
    pub const ZERO: Self = Self {
        lo: 0,
        mid: 0,
        hi: 0,
    };
    /// A unit weight.
    pub const ONE: Self = Self {
        lo: 0,
        mid: 0,
        hi: 1,
    };
    /// The largest representable total, where sums saturate.
    pub const MAX: Self = Self {
        lo: u64::MAX,
        mid: u64::MAX,
        hi: u64::MAX,
    };

    /// The representation of a non-negative finite `value` below 2^64, rounded to the
    /// nearest multiple of 2^-128 (ties to even; exact for every value of at least
    /// [`MIN_WEIGHT`]); `None` for a negative, NaN or infinite value or one of 2^64 or
    /// more. Use it for totals; a single observation's weight should also pass
    /// [`is_valid_weight`].
    #[inline]
    pub fn from_f64(value: f64) -> Option<Self> {
        if !(0.0..INTEGER_LIMIT).contains(&value) {
            return None;
        }
        let bits = value.to_bits();
        let biased = ((bits >> 52) & 0x7ff) as i32;
        let fraction = bits & ((1 << 52) - 1);
        let (mantissa, exponent) = if biased == 0 {
            (fraction, -1074)
        } else {
            (fraction | (1 << 52), biased - 1075)
        };
        // value = mantissa * 2^exponent = mantissa * 2^shift units of 2^-128.
        let shift = exponent + FRACTION_BITS as i32;
        if shift >= 0 {
            let shift = shift as u32;
            let (limb, offset) = (shift / 64, shift % 64);
            // mantissa < 2^53 and offset < 64, so this fits in 117 bits; value < 2^64
            // keeps it below 2^192.
            let wide = u128::from(mantissa) << offset;
            let mut limbs = [0u64; 3];
            limbs[limb as usize] = wide as u64;
            if limb < 2 {
                limbs[limb as usize + 1] = (wide >> 64) as u64;
            }
            return Some(Self {
                lo: limbs[0],
                mid: limbs[1],
                hi: limbs[2],
            });
        }
        // Below 2^-75 with low bits set: round to the nearest unit, ties to even.
        let r = (-shift) as u32;
        if r > 64 {
            return Some(Self::ZERO);
        }
        let m = u128::from(mantissa);
        let quotient = m >> r;
        let remainder = m & ((1u128 << r) - 1);
        let half = 1u128 << (r - 1);
        let up = remainder > half || (remainder == half && quotient & 1 == 1);
        Some(Self {
            lo: (quotient + u128::from(up)) as u64,
            mid: 0,
            hi: 0,
        })
    }

    /// The representation of an observation weight that passed [`is_valid_weight`]:
    /// exact from [`MIN_EXACT_WEIGHT`], rounded to a multiple of 2^-128 below it.
    #[inline(always)]
    pub fn from_weight(weight: f64) -> Self {
        debug_assert!(is_valid_weight(weight), "invalid weight {weight}");
        // Whole-number weights (pixel counts, run lengths) skip the bit decomposition.
        let whole = weight as u64;
        if whole as f64 == weight {
            return Self::from_count(whole);
        }
        Self::from_f64(weight).unwrap_or(Self::ZERO)
    }

    /// [`Self::from_weight`] for a valid weight, zero otherwise: the share an accumulator
    /// would add for `weight`. Coverage sums use it, so the area an accumulator skips is
    /// left out of the area it is compared with too.
    #[inline(always)]
    pub fn from_weight_or_zero(weight: f64) -> Self {
        if is_valid_weight(weight) {
            Self::from_weight(weight)
        } else {
            Self::ZERO
        }
    }

    /// A whole number of unit weights.
    #[inline(always)]
    pub fn from_count(count: u64) -> Self {
        Self {
            lo: 0,
            mid: 0,
            hi: count,
        }
    }

    /// The sum rounded to the nearest `f64` (ties to even).
    #[inline]
    pub fn to_f64(self) -> f64 {
        if self.lo == 0 && self.mid == 0 && self.hi < (1 << 53) {
            // Whole numbers below 2^53, such as unit-weight counts, convert exactly.
            return self.hi as f64;
        }
        // Take the 64 leading bits of the 192-bit value, fold any lower bits into a
        // sticky lowest bit, and let the hardware u64-to-f64 conversion round: 64 bits
        // keep 11 below `f64`'s 53, so the sticky bit only settles ties. Scaling by a
        // power of two is then exact.
        let (leading, sticky, scale) = if self.hi != 0 {
            let lz = self.hi.leading_zeros();
            if lz == 0 {
                (self.hi, (self.mid | self.lo) != 0, 0)
            } else {
                (
                    (self.hi << lz) | (self.mid >> (64 - lz)),
                    (self.mid << lz) != 0 || self.lo != 0,
                    -(lz as i32),
                )
            }
        } else if self.mid != 0 {
            let lz = self.mid.leading_zeros();
            if lz == 0 {
                (self.mid, self.lo != 0, -64)
            } else {
                (
                    (self.mid << lz) | (self.lo >> (64 - lz)),
                    (self.lo << lz) != 0,
                    -64 - lz as i32,
                )
            }
        } else {
            (self.lo, false, -128)
        };
        (leading | u64::from(sticky)) as f64 * pow2(scale)
    }

    /// Whether the sum is zero.
    #[inline(always)]
    pub fn is_zero(self) -> bool {
        (self.lo | self.mid | self.hi) == 0
    }

    /// The sum of `self` and `other`, or `None` if it reaches 2^64.
    #[inline(always)]
    pub fn checked_add(self, other: Self) -> Option<Self> {
        let (lo, c0) = self.lo.overflowing_add(other.lo);
        let mid = u128::from(self.mid) + u128::from(other.mid) + u128::from(c0);
        let hi = self
            .hi
            .checked_add(other.hi)?
            .checked_add((mid >> 64) as u64)?;
        Some(Self {
            lo,
            mid: mid as u64,
            hi,
        })
    }

    /// The sum of `self` and `other`, saturating at [`Self::MAX`].
    #[inline(always)]
    pub fn saturating_add(self, other: Self) -> Self {
        self.checked_add(other).unwrap_or(Self::MAX)
    }

    /// Add `other` to `self` in place, saturating.
    #[inline(always)]
    pub fn add_assign(&mut self, other: Self) {
        *self = self.saturating_add(other);
    }

    /// The 24-byte little-endian encoding used by spill runs and partial states.
    #[inline]
    pub fn to_le_bytes(self) -> [u8; ENCODED_BYTES] {
        let mut out = [0u8; ENCODED_BYTES];
        out[0..8].copy_from_slice(&self.lo.to_le_bytes());
        out[8..16].copy_from_slice(&self.mid.to_le_bytes());
        out[16..24].copy_from_slice(&self.hi.to_le_bytes());
        out
    }

    /// Decode [`Self::to_le_bytes`].
    #[inline]
    pub fn from_le_bytes(bytes: [u8; ENCODED_BYTES]) -> Self {
        let limb = |i: usize| u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap());
        Self {
            lo: limb(0),
            mid: limb(8),
            hi: limb(16),
        }
    }
}

/// A fraction `q` of an exact total, `q · total`, held exactly so an exact sum can be
/// compared with it without rounding the sums (see [`ExactWeight::reaches`]).
///
/// `q` is a decimal fraction (`p90`, a 0.9 coverage cutoff) that `f64` holds only to
/// within half an ulp, and `0.9` is slightly above nine tenths. So that nine of ten equal
/// weights still reach `q = 0.9`, the threshold is `q · (1 - 4ε) · total`: a sum within
/// four ulps of `q` (relative) below the exact product counts as reaching it. The
/// threshold is still a fixed function of the exact total, so the outcome does not depend
/// on the order the sums were built in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScaledTotal {
    /// `total · m` for `q = m · 2^-shift`, little-endian limbs.
    product: [u64; 4],
    shift: u32,
}

impl ScaledTotal {
    /// `q · total`, less the four-ulp allowance for `q`'s own rounding, for a finite `q`
    /// in [0, 1]; values outside are clamped.
    pub fn new(total: ExactWeight, q: f64) -> Self {
        let q = if q.is_nan() { 0.0 } else { q.clamp(0.0, 1.0) };
        let q = q * (1.0 - 4.0 * f64::EPSILON);
        let bits = q.to_bits();
        let biased = ((bits >> 52) & 0x7ff) as i32;
        let fraction = bits & ((1 << 52) - 1);
        let (mantissa, exponent) = if biased == 0 {
            (fraction, -1074)
        } else {
            (fraction | (1 << 52), biased - 1075)
        };
        // q <= 1 makes the exponent at most -52, so the shift is positive.
        let shift = (-exponent) as u32;
        let mut product = [0u64; 4];
        let mut carry = 0u128;
        for (i, limb) in [total.lo, total.mid, total.hi].into_iter().enumerate() {
            let wide = u128::from(limb) * u128::from(mantissa) + carry;
            product[i] = wide as u64;
            carry = wide >> 64;
        }
        product[3] = carry as u64;
        Self { product, shift }
    }

    /// `q · total` as an `f64`, within a few ulps: for interpolation, not comparison.
    pub fn to_f64(&self) -> f64 {
        let [a, b, c, d] = self.product;
        // product = [b, c, d] · 2^64 + a, in units of 2^-128 · 2^-shift.
        let high = ExactWeight {
            lo: b,
            mid: c,
            hi: d,
        }
        .to_f64();
        let shift = self.shift as i32;
        scale_by_pow2(high, 64 - shift) + scale_by_pow2(a as f64, -128 - shift)
    }
}

/// `x · 2^e`, in steps that keep each power of two a normal `f64`.
fn scale_by_pow2(mut x: f64, mut e: i32) -> f64 {
    while e < -1000 {
        x *= pow2(-1000);
        e += 1000;
    }
    x * pow2(e)
}

/// Bit length of a little-endian limb array.
fn bit_len(limbs: &[u64]) -> u32 {
    for (i, &l) in limbs.iter().enumerate().rev() {
        if l != 0 {
            return 64 * i as u32 + (64 - l.leading_zeros());
        }
    }
    0
}

impl ExactWeight {
    /// Whether `self >= q · total` (with [`ScaledTotal`]'s allowance for `q`'s rounding),
    /// compared exactly: a cumulative weight reaches a rank, or a valid area a coverage
    /// threshold, whatever order the sums were built in.
    pub fn reaches(self, threshold: &ScaledTotal) -> bool {
        // Compare self · 2^shift with total · m.
        let lhs = [self.lo, self.mid, self.hi];
        let (lhs_bits, rhs_bits) = (bit_len(&lhs), bit_len(&threshold.product));
        if rhs_bits == 0 {
            return true;
        }
        if lhs_bits == 0 {
            return false;
        }
        let shifted_bits = u64::from(lhs_bits) + u64::from(threshold.shift);
        if shifted_bits != u64::from(rhs_bits) {
            return shifted_bits > u64::from(rhs_bits);
        }
        // Equal lengths, both at most 256 bits: shift self into four limbs.
        let (limb_shift, bit_shift) = ((threshold.shift / 64) as usize, threshold.shift % 64);
        let mut shifted = [0u64; 4];
        for (i, &l) in lhs.iter().enumerate() {
            let at = i + limb_shift;
            if at < 4 {
                shifted[at] |= l << bit_shift;
            }
            if bit_shift > 0 && at + 1 < 4 {
                shifted[at + 1] |= l >> (64 - bit_shift);
            }
        }
        shifted.iter().rev().cmp(threshold.product.iter().rev()) != Ordering::Less
    }
}

impl PartialOrd for ExactWeight {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ExactWeight {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.hi, self.mid, self.lo).cmp(&(other.hi, other.mid, other.lo))
    }
}

impl std::iter::Sum for ExactWeight {
    fn sum<I: Iterator<Item = Self>>(iter: I) -> Self {
        iter.fold(Self::ZERO, Self::saturating_add)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sums_are_independent_of_order_and_correctly_rounded() {
        let w = ExactWeight::from_weight(0.1);
        // Fourteen 0.1s: f64 sums give 1.4000000000000001 in one order and 1.4 after
        // a 2 + 12 split; the exact sum is the same both ways, and is the f64 nearest
        // to fourteen times the f64 value 0.1 (0.1000000000000000055...).
        let all: ExactWeight = std::iter::repeat_n(w, 14).sum();
        let split = std::iter::repeat_n(w, 2)
            .sum::<ExactWeight>()
            .saturating_add(std::iter::repeat_n(w, 12).sum());
        assert_eq!(all, split);
        assert_eq!(all.to_f64(), 1.400_000_000_000_000_1);
        let thirteen: ExactWeight = std::iter::repeat_n(w, 13).sum();
        assert_eq!(thirteen.to_f64(), 1.3);
    }

    #[test]
    fn every_valid_weight_is_held_exactly() {
        for w in [
            1.0,
            0.25,
            0.1,
            1e-3,
            8e-10,
            6.4e-19,
            1e-22,
            MIN_EXACT_WEIGHT,
            MIN_EXACT_WEIGHT * 1.000_000_000_000_000_2,
            MIN_WEIGHT,
            123.456,
            2.0f64.powi(53) + 2.0,
            MAX_WEIGHT,
            MAX_WEIGHT * 0.999_999_999_999_999_9,
        ] {
            assert!(is_valid_weight(w), "{w}");
            assert_eq!(ExactWeight::from_weight(w).to_f64(), w, "{w}");
        }
        assert_eq!(
            ExactWeight::from_count(1 << 40).to_f64(),
            (1u64 << 40) as f64
        );
        assert_eq!(ExactWeight::ONE, ExactWeight::from_f64(1.0).unwrap());
    }

    #[test]
    fn conversion_rounds_to_nearest_even_with_sticky_bits() {
        let one = ExactWeight::ONE;
        let tie = one.saturating_add(ExactWeight::from_f64(2.0f64.powi(-53)).unwrap());
        assert_eq!(tie.to_f64(), 1.0);
        let above = tie.saturating_add(ExactWeight::from_f64(2.0f64.powi(-120)).unwrap());
        assert_eq!(above.to_f64(), 1.0 + f64::EPSILON);
        // Values below 2^-75 round to units of 2^-128.
        assert_eq!(
            ExactWeight::from_f64(2.0f64.powi(-130)),
            Some(ExactWeight::ZERO)
        );
        let unit = ExactWeight::from_f64(2.0f64.powi(-128)).unwrap();
        assert_eq!(unit.to_f64(), 2.0f64.powi(-128));
        assert_eq!(
            ExactWeight::from_f64(1.5 * 2.0f64.powi(-128))
                .unwrap()
                .to_f64(),
            2.0f64.powi(-127)
        );
        // Large totals with fractional parts.
        let big = ExactWeight::from_f64(2.0f64.powi(60))
            .unwrap()
            .saturating_add(ExactWeight::from_weight(0.75));
        assert_eq!(big.to_f64(), 2.0f64.powi(60));
    }

    #[test]
    fn invalid_weights_and_totals() {
        for bad in [
            f64::NAN,
            f64::INFINITY,
            -1.0,
            0.0,
            MIN_WEIGHT / 2.0,
            MAX_WEIGHT * 2.0,
        ] {
            assert!(!is_valid_weight(bad), "{bad}");
        }
        assert_eq!(ExactWeight::from_f64(0.0), Some(ExactWeight::ZERO));
        assert_eq!(ExactWeight::from_f64(-0.5), None);
        assert_eq!(ExactWeight::from_f64(f64::NAN), None);
        assert_eq!(ExactWeight::from_f64(INTEGER_LIMIT), None);
        let big = ExactWeight::from_f64(INTEGER_LIMIT / 2.0).unwrap();
        assert_eq!(big.checked_add(big), None);
        assert_eq!(
            big.saturating_add(big).saturating_add(big),
            ExactWeight::MAX
        );
        assert!(ExactWeight::MAX > big && big > ExactWeight::ONE);
    }

    /// The conversion through `u128`, kept as an independent reference.
    fn reference_to_f64(w: ExactWeight) -> f64 {
        let top = (u128::from(w.hi) << 64) | u128::from(w.mid);
        if top == 0 {
            return w.lo as f64 * pow2(-128);
        }
        let lz = top.leading_zeros();
        if lz <= 64 {
            let drop = 64 - lz;
            let (kept, sticky) = if drop == 64 {
                (top, w.lo != 0)
            } else {
                (
                    (top << lz) | u128::from(w.lo >> drop),
                    w.lo & ((1u64 << drop) - 1) != 0,
                )
            };
            (kept | u128::from(sticky)) as f64 * pow2(drop as i32 - 128)
        } else {
            let k = lz - 64;
            ((top << (64 + k)) | (u128::from(w.lo) << k)) as f64 * pow2(-128 - k as i32)
        }
    }

    #[test]
    fn conversion_matches_a_u128_reference() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for i in 0..200_000 {
            // Sparse limbs and short bit patterns reach ties and every leading-zero count.
            let mut limb = || match next() % 4 {
                0 => 0,
                1 => next() >> (next() % 64),
                2 => (1u64 << (next() % 64)) | 1,
                _ => next(),
            };
            let w = ExactWeight {
                lo: limb(),
                mid: limb(),
                hi: limb(),
            };
            assert_eq!(w.to_f64(), reference_to_f64(w), "{i}: {w:?}");
        }
    }

    #[test]
    fn reaches_compares_exactly_with_a_fraction_of_the_total() {
        let tenth = ExactWeight::from_weight(0.1);
        let total: ExactWeight = std::iter::repeat_n(tenth, 12).sum();
        let nine: ExactWeight = std::iter::repeat_n(tenth, 9).sum();
        // Nine of twelve equal weights are exactly three quarters, although
        // 0.75 * total.to_f64() and nine.to_f64() round differently.
        let rank = ScaledTotal::new(total, 0.75);
        assert!(nine.reaches(&rank));
        let eight: ExactWeight = std::iter::repeat_n(tenth, 8).sum();
        assert!(!eight.reaches(&rank));
        assert!(nine
            .saturating_add(ExactWeight::from_f64(2f64.powi(-128)).unwrap())
            .reaches(&rank));
        // Boundaries.
        assert!(ExactWeight::ZERO.reaches(&ScaledTotal::new(total, 0.0)));
        assert!(!ExactWeight::ZERO.reaches(&rank));
        assert!(total.reaches(&ScaledTotal::new(total, 1.0)));
        assert!(!nine.reaches(&ScaledTotal::new(total, 1.0)));
        assert!(ExactWeight::MAX.reaches(&ScaledTotal::new(ExactWeight::MAX, 1.0)));
        // Tiny fractions of large totals and large fractions of tiny ones.
        let unit = ExactWeight::from_f64(2f64.powi(-128)).unwrap();
        assert!(unit.reaches(&ScaledTotal::new(ExactWeight::ONE, 2f64.powi(-128))));
        assert!(!unit.reaches(&ScaledTotal::new(ExactWeight::ONE, 2f64.powi(-127))));
        assert!(unit.reaches(&ScaledTotal::new(ExactWeight::MAX, 1e-300)));
        assert!((rank.to_f64() - 0.9).abs() < 1e-15);
        // 0.9 is slightly above nine tenths; nine of ten equal weights still reach it,
        // and so do nine of ten weights of 0.1.
        assert!(
            ExactWeight::from_count(9).reaches(&ScaledTotal::new(ExactWeight::from_count(10), 0.9))
        );
        let ten: ExactWeight = std::iter::repeat_n(tenth, 10).sum();
        assert!(nine.reaches(&ScaledTotal::new(ten, 0.9)));
        assert!(!eight.reaches(&ScaledTotal::new(ten, 0.9)));
        // A total with low bits set, and a fraction with a long mantissa.
        let odd = ExactWeight::from_f64(1.0 + 2f64.powi(-100))
            .unwrap()
            .saturating_add(unit);
        let third = 1.0 / 3.0;
        let scaled = ScaledTotal::new(odd, third).to_f64();
        assert!(
            (scaled - third).abs() <= 8.0 * f64::EPSILON * third,
            "{scaled}"
        );
        let half = ScaledTotal::new(ExactWeight::from_count(6), 0.5).to_f64();
        assert!((half - 3.0).abs() <= 3.0 * 8.0 * f64::EPSILON, "{half}");
        assert_eq!(ScaledTotal::new(ExactWeight::ONE, 5e-324).to_f64(), 5e-324);
    }

    #[test]
    fn reaches_matches_a_rational_reference() {
        // total · m / 2^shift against small integer sums, checked with u128 arithmetic.
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..100_000 {
            let total = next() % 1_000_000 + 1;
            let q = (next() % (1 << 20)) as f64 / (1u64 << 20) as f64;
            let cum = next() % (total + 1);
            // q = n / 2^20 exactly, so cum >= q·total iff cum · 2^20 >= n · total.
            let n = (q * (1u64 << 20) as f64) as u128;
            let expected = u128::from(cum) << 20 >= n * u128::from(total);
            let got = ExactWeight::from_count(cum)
                .reaches(&ScaledTotal::new(ExactWeight::from_count(total), q));
            assert_eq!(got, expected, "{cum} vs {q} * {total}");
        }
    }

    #[test]
    fn bytes_round_trip() {
        let w = std::iter::repeat_n(ExactWeight::from_weight(0.3), 5).sum::<ExactWeight>();
        assert_eq!(ExactWeight::from_le_bytes(w.to_le_bytes()), w);
    }
}
