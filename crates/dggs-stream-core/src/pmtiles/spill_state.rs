//! Property values as bytes in temporary files: a tag and the value, little-endian.
use std::borrow::Cow;
use std::io::{self, Read, Write};

use super::mvt::{FeatureProperties, MvtValue};
use crate::aggregator::multi_horizon::{sharded_map::AccumulatorMerge, spill::SpillAccumulator};

pub(super) fn read_array<R: Read, const N: usize>(r: &mut R) -> io::Result<[u8; N]> {
    let mut buf = [0u8; N];
    r.read_exact(&mut buf)?;
    Ok(buf)
}

fn read_f64<R: Read>(r: &mut R) -> io::Result<f64> {
    Ok(f64::from_le_bytes(read_array(r)?))
}

fn write_str<W: Write>(w: &mut W, s: &str) -> io::Result<()> {
    let len = u32::try_from(s.len())
        .map_err(|_| io::Error::other("property string longer than 4 GiB"))?;
    w.write_all(&len.to_le_bytes())?;
    w.write_all(s.as_bytes())
}

fn read_string<R: Read>(r: &mut R) -> io::Result<String> {
    let len = u32::from_le_bytes(read_array(r)?) as usize;
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf)?;
    String::from_utf8(buf).map_err(io::Error::other)
}

fn unknown_tag(tag: u8) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("corrupt export run: unknown value tag {tag}"),
    )
}

impl MvtValue {
    pub(super) fn write_state<W: Write>(&self, w: &mut W) -> io::Result<()> {
        match self {
            MvtValue::String(s) => {
                w.write_all(&[0])?;
                write_str(w, s)
            }
            MvtValue::HexStr(bytes, len) => {
                w.write_all(&[1, *len])?;
                w.write_all(&bytes[..usize::from(*len).min(bytes.len())])
            }
            MvtValue::Float(v) => {
                w.write_all(&[2])?;
                w.write_all(&v.to_le_bytes())
            }
            MvtValue::Double(v) => {
                w.write_all(&[3])?;
                w.write_all(&v.to_le_bytes())
            }
            MvtValue::Int(v) => {
                w.write_all(&[4])?;
                w.write_all(&v.to_le_bytes())
            }
            MvtValue::UInt(v) => {
                w.write_all(&[5])?;
                w.write_all(&v.to_le_bytes())
            }
            MvtValue::Bool(v) => w.write_all(&[6, u8::from(*v)]),
        }
    }

    pub(super) fn read_state<R: Read>(r: &mut R) -> io::Result<Self> {
        let [tag] = read_array(r)?;
        Ok(match tag {
            0 => MvtValue::String(read_string(r)?),
            1 => {
                let [len] = read_array(r)?;
                let mut bytes = [0u8; 16];
                let n = usize::from(len).min(bytes.len());
                r.read_exact(&mut bytes[..n])?;
                MvtValue::HexStr(bytes, len)
            }
            2 => MvtValue::Float(f32::from_le_bytes(read_array(r)?)),
            3 => MvtValue::Double(read_f64(r)?),
            4 => MvtValue::Int(i64::from_le_bytes(read_array(r)?)),
            5 => MvtValue::UInt(u64::from_le_bytes(read_array(r)?)),
            6 => {
                let [b] = read_array(r)?;
                MvtValue::Bool(b != 0)
            }
            other => return Err(unknown_tag(other)),
        })
    }
}

impl AccumulatorMerge for FeatureProperties {
    fn merge(&mut self, _other: &Self) {
        unreachable!("features are kept apart, in lists");
    }

    fn heap_bytes(&self) -> usize {
        let FeatureProperties::Generic(properties) = self else {
            return 0;
        };
        properties.capacity() * size_of::<(Cow<'static, str>, MvtValue)>()
            + properties
                .iter()
                .map(|(key, value)| {
                    let key = match key {
                        Cow::Owned(key) => key.capacity(),
                        Cow::Borrowed(_) => 0,
                    };
                    key + match value {
                        MvtValue::String(s) => s.capacity(),
                        _ => 0,
                    }
                })
                .sum::<usize>()
    }
}

impl SpillAccumulator for FeatureProperties {
    fn write_state(&self, w: &mut impl Write) -> io::Result<()> {
        match self {
            FeatureProperties::Continuous {
                cell_id,
                resolution,
                mean,
                sum,
                stddev,
                count,
                min,
                max,
            } => {
                w.write_all(&[0, *resolution])?;
                w.write_all(&cell_id.to_le_bytes())?;
                for v in [mean, sum, stddev, count, min, max] {
                    w.write_all(&v.to_le_bytes())?;
                }
                Ok(())
            }
            FeatureProperties::Categorical {
                cell_id,
                resolution,
                majority,
                majority_fraction,
                distinct_classes,
                entropy,
                count,
            } => {
                w.write_all(&[1, *resolution])?;
                w.write_all(&cell_id.to_le_bytes())?;
                w.write_all(&majority.to_le_bytes())?;
                w.write_all(&distinct_classes.to_le_bytes())?;
                for v in [majority_fraction, entropy, count] {
                    w.write_all(&v.to_le_bytes())?;
                }
                Ok(())
            }
            FeatureProperties::Generic(properties) => {
                w.write_all(&[2])?;
                let len = u32::try_from(properties.len())
                    .map_err(|_| io::Error::other("too many properties on one feature"))?;
                w.write_all(&len.to_le_bytes())?;
                for (key, value) in properties {
                    write_str(w, key)?;
                    value.write_state(w)?;
                }
                Ok(())
            }
        }
    }

    fn read_state(r: &mut impl Read, _limit: usize) -> io::Result<Self> {
        let [tag] = read_array(r)?;
        match tag {
            0 => {
                let [resolution] = read_array(r)?;
                Ok(FeatureProperties::Continuous {
                    cell_id: u64::from_le_bytes(read_array(r)?),
                    resolution,
                    mean: read_f64(r)?,
                    sum: read_f64(r)?,
                    stddev: read_f64(r)?,
                    count: read_f64(r)?,
                    min: read_f64(r)?,
                    max: read_f64(r)?,
                })
            }
            1 => {
                let [resolution] = read_array(r)?;
                Ok(FeatureProperties::Categorical {
                    cell_id: u64::from_le_bytes(read_array(r)?),
                    resolution,
                    majority: i64::from_le_bytes(read_array(r)?),
                    distinct_classes: u32::from_le_bytes(read_array(r)?),
                    majority_fraction: read_f64(r)?,
                    entropy: read_f64(r)?,
                    count: read_f64(r)?,
                })
            }
            2 => {
                let len = u32::from_le_bytes(read_array(r)?);
                let mut properties = Vec::new();
                for _ in 0..len {
                    let key = Cow::Owned(read_string(r)?);
                    properties.push((key, MvtValue::read_state(r)?));
                }
                Ok(FeatureProperties::Generic(properties))
            }
            other => Err(unknown_tag(other)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn properties_round_trip() {
        for properties in [
            FeatureProperties::Continuous {
                cell_id: u64::MAX - 1,
                resolution: 5,
                mean: 1.5,
                sum: -2.5,
                stddev: 0.25,
                count: 7.0,
                min: f64::NAN,
                max: f64::INFINITY,
            },
            FeatureProperties::Categorical {
                cell_id: 12,
                resolution: 9,
                majority: -3,
                majority_fraction: 0.75,
                distinct_classes: 4,
                entropy: 1.25,
                count: 8.5,
            },
            FeatureProperties::Generic(vec![
                ("naïve".into(), MvtValue::String("héllo".into())),
                ("hex".into(), MvtValue::from_hex_u64(0x85283473fffffff)),
                ("f".into(), MvtValue::Float(1.5)),
                ("i".into(), MvtValue::Int(-7)),
                ("b".into(), MvtValue::Bool(true)),
            ]),
            FeatureProperties::default(),
        ] {
            let mut buf = Vec::new();
            properties.write_state(&mut buf).unwrap();
            let mut input = &buf[..];
            let back = FeatureProperties::read_state(&mut input, usize::MAX).unwrap();
            assert!(input.is_empty());
            // Compared as bytes, since NaN is not equal to itself.
            let mut again = Vec::new();
            back.write_state(&mut again).unwrap();
            assert_eq!(again, buf);
            assert_eq!(
                std::mem::discriminant(&back),
                std::mem::discriminant(&properties)
            );
            for len in 0..buf.len() {
                assert!(FeatureProperties::read_state(&mut &buf[..len], usize::MAX).is_err());
            }
        }
        assert!(FeatureProperties::read_state(&mut &[9u8][..], usize::MAX).is_err());
        assert!(MvtValue::read_state(&mut &[9u8][..]).is_err());
    }
}
