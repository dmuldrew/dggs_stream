//! Fast zero-allocation hexadecimal formatting and parsing for 64-bit grid cell indices.

/// The 8 hexadecimal digits of `val` as ASCII, most significant digit in the top byte.
#[inline(always)]
fn hex_digits(val: u32) -> u64 {
    // Spread the nibbles over the bytes, then turn all 8 into ASCII at once: digits above
    // 9 also skip the 0x27 characters between '9' and 'a'.
    let x = u64::from(val);
    let x = (x | (x << 16)) & 0x0000_ffff_0000_ffff;
    let x = (x | (x << 8)) & 0x00ff_00ff_00ff_00ff;
    let x = (x | (x << 4)) & 0x0f0f_0f0f_0f0f_0f0f;
    let letters = ((x + 0x0606_0606_0606_0606) >> 4) & 0x0101_0101_0101_0101;
    x + 0x3030_3030_3030_3030 + letters * 0x27
}

/// Format a u64 as lowercase hexadecimal ASCII bytes into a fixed 16-byte buffer with zero heap allocations.
/// Returns the slice of valid ASCII bytes.
#[inline(always)]
pub fn fast_hex_u64(val: u64, buf: &mut [u8; 16]) -> &[u8] {
    buf[..8].copy_from_slice(&hex_digits((val >> 32) as u32).to_be_bytes());
    buf[8..].copy_from_slice(&hex_digits(val as u32).to_be_bytes());
    // Zero keeps one digit.
    &buf[((val | 1).leading_zeros() / 4) as usize..]
}

/// [`fast_hex_u64`] as a string slice.
#[inline(always)]
pub fn fast_hex_str(val: u64, buf: &mut [u8; 16]) -> &str {
    // SAFETY: `fast_hex_u64` returns only ASCII digits and letters `a` to `f`.
    unsafe { std::str::from_utf8_unchecked(fast_hex_u64(val, buf)) }
}

/// Format a `u64` directly into a lowercase hexadecimal `String` without UTF-8 re-validation.
#[inline]
pub fn fast_hex_string(val: u64) -> String {
    let mut buf = [0u8; 16];
    fast_hex_str(val, &mut buf).to_owned()
}

/// Parse a hexadecimal ASCII string into a u64 with zero heap allocations.
#[inline(always)]
pub fn parse_hex_u64(s: &str) -> Option<u64> {
    let bytes = s.trim().as_bytes();
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }

    let mut val: u64 = 0;
    for &b in bytes {
        let nibble = match b {
            b'0'..=b'9' => (b - b'0') as u64,
            b'a'..=b'f' => (b - b'a' + 10) as u64,
            b'A'..=b'F' => (b - b'A' + 10) as u64,
            _ => return None,
        };
        val = (val << 4) | nibble;
    }
    Some(val)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_matches_the_standard_formatter_at_every_length() {
        let mut buf = [0u8; 16];
        for shift in 0..64 {
            for bits in [
                u64::MAX,
                0x0123_4567_89ab_cdef,
                0xfedc_ba98_7654_3210,
                0x9a9a_a9a9_0f0f_f0f0,
            ] {
                let val = bits >> shift;
                assert_eq!(fast_hex_str(val, &mut buf), format!("{val:x}"));
                assert_eq!(parse_hex_u64(&fast_hex_string(val)), Some(val));
            }
        }
    }

    #[test]
    fn test_fast_hex_u64() {
        let mut buf = [0u8; 16];

        let val = 0x8828308281fffffu64;
        let hex_slice = fast_hex_u64(val, &mut buf);
        let s = std::str::from_utf8(hex_slice).unwrap();
        assert_eq!(s, format!("{:x}", val));

        let zero_slice = fast_hex_u64(0, &mut buf);
        let s_zero = std::str::from_utf8(zero_slice).unwrap();
        assert_eq!(s_zero, "0");

        let max_slice = fast_hex_u64(u64::MAX, &mut buf);
        let s_max = std::str::from_utf8(max_slice).unwrap();
        assert_eq!(s_max, "ffffffffffffffff");

        assert_eq!(fast_hex_string(val), format!("{val:x}"));
        assert_eq!(fast_hex_string(0), "0");
        assert_eq!(fast_hex_string(u64::MAX), "ffffffffffffffff");
    }

    #[test]
    fn test_parse_hex_u64() {
        let val = 0x8828308281fffffu64;
        let s = "8828308281fffff";
        assert_eq!(parse_hex_u64(s), Some(val));

        let s_upper = "8828308281FFFFF";
        assert_eq!(parse_hex_u64(s_upper), Some(val));

        assert_eq!(parse_hex_u64("0"), Some(0));
        assert_eq!(parse_hex_u64("ffffffffffffffff"), Some(u64::MAX));
        assert_eq!(parse_hex_u64("invalid_hex"), None);
    }
}
