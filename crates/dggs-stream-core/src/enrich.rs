//! Tagging points with the statistics of the cells they fall in, such as the land cover or
//! population a raster scan found there.
//!
//! A point at its coordinate takes the values of its one cell. A point spread over an
//! accuracy radius ([`point_shares`](crate::points::point_shares)) combines each statistic
//! over the cells holding a value, weighted by its fraction in each:
//!
//! - numbers by weighted mean ([`MeanMix`]);
//! - categories (integers, booleans, text) by the value with the largest total fraction
//!   ([`ModeMix`]);
//! - histograms by the weighted mean of each cell's shares ([`HistogramMix`]), from which
//!   the majority class and its share follow.
//!
//! A point with a value in one cell only takes that value as it is, so plain points match a
//! join on the cell id exactly. [`CellLookup`] does this for whole rows; the mixes are what
//! an engine with its own join and grouping needs.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use rustc_hash::FxHashMap;
use serde_json::{Map, Number, Value};

use crate::error::{DggsStreamError, Result};
use crate::grid::GridKind;

fn invalid(message: impl Into<String>) -> DggsStreamError {
    DggsStreamError::InvalidParameter(message.into())
}

/// Whether a share counts: a point has a positive part of itself in a cell.
fn is_share(fraction: f64) -> bool {
    fraction.is_finite() && fraction > 0.0
}

/// The weighted mean of a number over cells.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct MeanMix {
    weighted: f64,
    fraction: f64,
    cells: u64,
    first: f64,
}

impl MeanMix {
    /// Add a cell's value; a non-positive fraction adds nothing.
    pub fn add(&mut self, value: f64, fraction: f64) {
        if !is_share(fraction) {
            return;
        }
        if self.cells == 0 {
            self.first = value;
        }
        self.weighted += fraction * value;
        self.fraction += fraction;
        self.cells += 1;
    }

    pub fn merge(&mut self, other: &Self) {
        if other.cells == 0 {
            return;
        }
        if self.cells == 0 {
            *self = *other;
            return;
        }
        self.weighted += other.weighted;
        self.fraction += other.fraction;
        self.cells += other.cells;
    }

    /// The mean, or a lone cell's value as it is; `None` without cells.
    pub fn finish(&self) -> Option<f64> {
        match self.cells {
            0 => None,
            1 => Some(self.first),
            _ => Some(self.weighted / self.fraction),
        }
    }
}

/// The category with the largest total fraction over cells.
#[derive(Debug, Clone, PartialEq)]
pub struct ModeMix<K: Ord> {
    fractions: BTreeMap<K, f64>,
}

impl<K: Ord> Default for ModeMix<K> {
    fn default() -> Self {
        Self {
            fractions: BTreeMap::new(),
        }
    }
}

impl<K: Ord + Clone> ModeMix<K> {
    /// Add a cell's category; a non-positive fraction adds nothing.
    pub fn add(&mut self, value: K, fraction: f64) {
        if is_share(fraction) {
            *self.fractions.entry(value).or_insert(0.0) += fraction;
        }
    }

    pub fn merge(&mut self, other: &Self) {
        for (value, fraction) in &other.fractions {
            *self.fractions.entry(value.clone()).or_insert(0.0) += fraction;
        }
    }

    /// The category with the largest total; the smallest of equals.
    pub fn finish(&self) -> Option<&K> {
        largest(self.fractions.iter()).map(|(value, _)| value)
    }
}

/// The first of the largest shares.
fn largest<'a, K>(shares: impl Iterator<Item = (&'a K, &'a f64)>) -> Option<(&'a K, f64)> {
    let mut best: Option<(&K, f64)> = None;
    for (key, &share) in shares {
        if best.is_none_or(|(_, top)| share > top) {
            best = Some((key, share));
        }
    }
    best
}

/// What a histogram entry counts: a class by name, or values within `[lower, upper)`.
#[derive(Debug, Clone, PartialEq)]
pub enum HistogramKey {
    Class(String),
    Bin(f64, f64),
}

impl Eq for HistogramKey {}

impl PartialOrd for HistogramKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Classes in numeric order where they are numbers, then by text; bins by bounds.
impl Ord for HistogramKey {
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Class(a), Self::Class(b)) => {
                let number = |s: &str| s.trim().parse::<f64>().ok().filter(|v| !v.is_nan());
                match (number(a), number(b)) {
                    (Some(x), Some(y)) => x.total_cmp(&y).then_with(|| a.cmp(b)),
                    (Some(_), None) => Ordering::Less,
                    (None, Some(_)) => Ordering::Greater,
                    (None, None) => a.cmp(b),
                }
            }
            (Self::Bin(a, b), Self::Bin(c, d)) => a.total_cmp(c).then_with(|| b.total_cmp(d)),
            (Self::Class(_), Self::Bin(..)) => Ordering::Less,
            (Self::Bin(..), Self::Class(_)) => Ordering::Greater,
        }
    }
}

/// How a histogram is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistogramLayout {
    /// `{"41": 0.62, ...}`: classes.
    Object,
    /// `[[lower, upper, weight], ...]`: bins.
    Triples,
    /// `[{"class": 41, "weight": 0.62}, ...]`, from a scan with a histogram spec.
    ClassRecords,
    /// `[{"lower": 0, "upper": 10, "weight": 0.62}, ...]`.
    BinRecords,
}

/// One cell's histogram, as shares summing to 1. Empty for a cell without valid pixels.
#[derive(Debug, Clone, PartialEq)]
pub struct Histogram {
    /// `None` for an empty list, whose layout does not show.
    pub layout: Option<HistogramLayout>,
    pub shares: Vec<(HistogramKey, f64)>,
    /// Whether the weights as written already summed to 1 (to within their rounding).
    pub normalized: bool,
}

impl Histogram {
    /// Read a histogram written as JSON text.
    pub fn parse(text: &str) -> Result<Self> {
        let value: Value = serde_json::from_str(text)
            .map_err(|e| invalid(format!("histogram is not valid JSON: {e}")))?;
        Self::from_json(&value)
    }

    /// Read a histogram in any [`HistogramLayout`]; the weights may be counts, areas or
    /// shares.
    pub fn from_json(value: &Value) -> Result<Self> {
        let shape = || {
            let text = value.to_string();
            let head: String = text.chars().take(40).collect();
            invalid(format!(
                "histogram {head} is neither an object of class weights nor a list of bin or \
                 class weights"
            ))
        };
        let weight = |w: &Value| -> Result<Option<f64>> {
            match w {
                Value::Null => Ok(None),
                w => match w.as_f64().filter(|w| w.is_finite() && *w >= 0.0) {
                    Some(w) => Ok(Some(w)),
                    None => Err(invalid(format!(
                        "histogram weight must be finite and non-negative, got {w}"
                    ))),
                },
            }
        };
        let mut layout = None;
        let mut entries: Vec<(HistogramKey, f64)> = Vec::new();
        let mut add = |found: HistogramLayout, key: HistogramKey, w: &Value| -> Result<()> {
            if layout.is_some_and(|l| l != found) {
                return Err(invalid("histogram mixes class and bin layouts"));
            }
            layout = Some(found);
            entries.extend(weight(w)?.map(|w| (key, w)));
            Ok(())
        };
        match value {
            Value::Object(classes) => {
                for (class, w) in classes {
                    add(
                        HistogramLayout::Object,
                        HistogramKey::Class(class.clone()),
                        w,
                    )?;
                }
                layout = Some(HistogramLayout::Object);
            }
            Value::Array(items) => {
                for item in items {
                    match item {
                        Value::Array(t) => {
                            let [lower, upper, w] = t.as_slice() else {
                                return Err(shape());
                            };
                            let bounds = lower.as_f64().zip(upper.as_f64()).ok_or_else(shape)?;
                            let key = HistogramKey::Bin(bounds.0, bounds.1);
                            add(HistogramLayout::Triples, key, w)?;
                        }
                        Value::Object(record) => {
                            let w = record.get("weight").ok_or_else(shape)?;
                            if let Some(class) = record.get("class") {
                                let name = match class {
                                    Value::String(s) => s.clone(),
                                    other => other.to_string(),
                                };
                                let key = HistogramKey::Class(name);
                                add(HistogramLayout::ClassRecords, key, w)?;
                            } else {
                                let bound = |k: &str| record.get(k).and_then(Value::as_f64);
                                let bounds =
                                    bound("lower").zip(bound("upper")).ok_or_else(shape)?;
                                let key = HistogramKey::Bin(bounds.0, bounds.1);
                                add(HistogramLayout::BinRecords, key, w)?;
                            }
                        }
                        _ => return Err(shape()),
                    }
                }
            }
            _ => return Err(shape()),
        }
        let total: f64 = entries.iter().map(|e| e.1).sum();
        let normalized = entries.is_empty() || (total - 1.0).abs() <= 1e-3;
        if total <= 0.0 {
            entries.clear();
        }
        for entry in &mut entries {
            entry.1 /= total;
        }
        Ok(Self {
            layout,
            shares: entries,
            normalized,
        })
    }
}

/// The weighted mean of histograms over cells.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct HistogramMix {
    layout: Option<HistogramLayout>,
    shares: BTreeMap<HistogramKey, f64>,
    fraction: f64,
}

impl HistogramMix {
    /// Add a cell's histogram. One without weight (a cell without valid pixels), or a
    /// non-positive fraction, adds nothing.
    pub fn add(&mut self, histogram: &Histogram, fraction: f64) -> Result<()> {
        if histogram.shares.is_empty() || !is_share(fraction) {
            return Ok(());
        }
        self.set_layout(histogram.layout)?;
        for (key, share) in &histogram.shares {
            match self.shares.get_mut(key) {
                Some(sum) => *sum += fraction * share,
                None => {
                    self.shares.insert(key.clone(), fraction * share);
                }
            }
        }
        self.fraction += fraction;
        Ok(())
    }

    pub fn merge(&mut self, other: &Self) -> Result<()> {
        if other.fraction <= 0.0 {
            return Ok(());
        }
        self.set_layout(other.layout)?;
        for (key, share) in &other.shares {
            *self.shares.entry(key.clone()).or_insert(0.0) += share;
        }
        self.fraction += other.fraction;
        Ok(())
    }

    fn set_layout(&mut self, layout: Option<HistogramLayout>) -> Result<()> {
        if self.layout.is_some() && self.layout != layout {
            return Err(invalid("histogram mixes class and bin layouts"));
        }
        self.layout = layout;
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.fraction <= 0.0
    }

    /// The largest class and its share, ties going to the smaller class; `None` for bins or
    /// without cells.
    pub fn majority(&self) -> Option<(&str, f64)> {
        match largest(self.shares.iter())? {
            (HistogramKey::Class(class), share) => Some((class, share / self.fraction)),
            _ => None,
        }
    }

    /// The mixed histogram as JSON, in the layout of the cells' own.
    pub fn to_json(&self) -> Value {
        let share = |w: f64| Value::from(w / self.fraction);
        let class = |c: &str| match c.parse::<i64>() {
            Ok(n) => Value::from(n),
            Err(_) => Value::from(c),
        };
        match self.layout.filter(|_| !self.is_empty()) {
            None => Value::Null,
            Some(HistogramLayout::Object) => Value::Object(
                self.shares
                    .iter()
                    .filter_map(|(k, &w)| match k {
                        HistogramKey::Class(c) => Some((c.clone(), share(w))),
                        HistogramKey::Bin(..) => None,
                    })
                    .collect(),
            ),
            Some(layout) => Value::Array(
                self.shares
                    .iter()
                    .map(|(k, &w)| {
                        let mut record = Map::new();
                        match k {
                            HistogramKey::Class(c) => {
                                record.insert("class".into(), class(c));
                            }
                            HistogramKey::Bin(lo, hi) if layout == HistogramLayout::Triples => {
                                return Value::from(vec![
                                    Value::from(*lo),
                                    Value::from(*hi),
                                    share(w),
                                ]);
                            }
                            HistogramKey::Bin(lo, hi) => {
                                record.insert("lower".into(), Value::from(*lo));
                                record.insert("upper".into(), Value::from(*hi));
                            }
                        }
                        record.insert("weight".into(), share(w));
                        Value::Object(record)
                    })
                    .collect(),
            ),
        }
    }

    /// The mixed histogram as the text a scan writes: classes in order with shares to 4
    /// decimals, or bins with shares to 6. `None` without cells.
    pub fn to_text(&self) -> Option<String> {
        if self.is_empty() {
            return None;
        }
        let entries: Vec<String> = self
            .shares
            .iter()
            .map(|(k, &w)| {
                let w = w / self.fraction;
                match k {
                    HistogramKey::Class(c) => format!("{}: {w:.4}", Value::from(c.as_str())),
                    HistogramKey::Bin(lo, hi) => {
                        let w = (w * 1e6).round_ties_even() / 1e6;
                        format!(
                            "[{}, {}, {}]",
                            Value::from(*lo),
                            Value::from(*hi),
                            Value::from(w)
                        )
                    }
                }
            })
            .collect();
        let body = entries.join(", ");
        Some(match self.shares.keys().next() {
            Some(HistogramKey::Bin(..)) => format!("[{body}]"),
            _ => format!("{{{body}}}"),
        })
    }
}

/// How a lookup column combines over cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatKind {
    /// Floating point: the weighted mean.
    Mean,
    /// The weighted mean, returned in single precision as the column is.
    MeanF32,
    /// Integers, booleans and text: the value with the largest total fraction.
    Mode,
}

/// A statistic of each cell of a [`CellLookup`].
#[derive(Debug, Clone)]
pub struct StatColumn {
    pub name: String,
    pub kind: StatKind,
    /// One value per cell; null where the cell has none, and [`NOT_FINITE`] for a number of
    /// a mean column that JSON cannot hold.
    pub values: Vec<Value>,
}

/// Stands for NaN or an infinity in a [`StatColumn`] of means. It makes the mean of every
/// point it has a share in null, whereas a null cell is left out of the mean.
pub const NOT_FINITE: &str = "NaN";

/// The name of the column mixed as a histogram, and of those read from a class histogram.
pub const HISTOGRAM_COLUMN: &str = "histogram";
const MAJORITY_CLASS: &str = "majority_class";
const MAJORITY_FRACTION: &str = "majority_fraction";

/// Per-cell statistics indexed for tagging points.
#[derive(Debug)]
pub struct CellLookup {
    grid: GridKind,
    resolution: u8,
    rows: FxHashMap<u64, usize>,
    columns: Vec<StatColumn>,
    /// Each cell's histogram, when a column needs it.
    histograms: Option<Vec<Option<Histogram>>>,
    /// Every histogram holds classes, so the majority columns are read from the mix.
    classes: bool,
    /// Histograms were written as text.
    text: bool,
    /// Every histogram was written as shares, so a lone cell's is returned as written.
    verbatim: bool,
}

/// A mode's values in order: numbers, then text, then booleans.
#[derive(Debug, Clone, PartialEq)]
struct Category(Value);

impl Eq for Category {}

impl PartialOrd for Category {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Category {
    fn cmp(&self, other: &Self) -> Ordering {
        let int = |n: &Number| n.as_i64().map(i128::from).or(n.as_u64().map(i128::from));
        match (&self.0, &other.0) {
            (Value::Number(a), Value::Number(b)) => match (int(a), int(b)) {
                (Some(a), Some(b)) => a.cmp(&b),
                _ => {
                    let float = |n: &Number| n.as_f64().unwrap_or(f64::NAN);
                    float(a).total_cmp(&float(b))
                }
            },
            (Value::String(a), Value::String(b)) => a.cmp(b),
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            (a, b) => {
                let rank = |v: &Value| match v {
                    Value::Number(_) => 0,
                    Value::String(_) => 1,
                    _ => 2,
                };
                rank(a).cmp(&rank(b))
            }
        }
    }
}

impl CellLookup {
    /// Index `cells`, each at `resolution` and given once, with their `columns`. A column
    /// named `histogram` is mixed as a histogram. `histogram` holds each cell's histogram
    /// for a `majority_class` or `majority_fraction` column when `columns` leaves the
    /// histogram out.
    pub fn new(
        grid: GridKind,
        resolution: u8,
        cells: &[u64],
        columns: Vec<StatColumn>,
        histogram: Option<Vec<Value>>,
    ) -> Result<Self> {
        let mut rows = FxHashMap::default();
        for (row, &cell) in cells.iter().enumerate() {
            if rows.insert(cell, row).is_some() {
                return Err(invalid(format!(
                    "cells repeat {} {cell}: each cell may appear once",
                    grid.index_column_name()
                )));
            }
        }
        if let Some(c) = columns.iter().find(|c| c.values.len() != cells.len()) {
            return Err(invalid(format!(
                "column '{}' has {} values for {} cells",
                c.name,
                c.values.len(),
                cells.len()
            )));
        }
        let shown = columns.iter().find(|c| c.name == HISTOGRAM_COLUMN);
        let majority = columns
            .iter()
            .any(|c| c.name == MAJORITY_CLASS || c.name == MAJORITY_FRACTION);
        let source = match shown {
            Some(c) => Some(&c.values),
            None => histogram.as_ref().filter(|_| majority),
        };
        let mut lookup = Self {
            grid,
            resolution,
            rows,
            histograms: None,
            classes: false,
            text: false,
            verbatim: false,
            columns: Vec::new(),
        };
        if let Some(values) = source {
            if values.len() != cells.len() {
                return Err(invalid("histogram has another length than the cells"));
            }
            let parsed = values
                .iter()
                .map(|v| match v {
                    Value::Null => Ok(None),
                    Value::String(text) => Histogram::parse(text).map(Some),
                    other => Histogram::from_json(other).map(Some),
                })
                .collect::<Result<Vec<_>>>();
            match parsed {
                Ok(parsed) => {
                    let mut layouts = parsed.iter().flatten().filter_map(|h| h.layout);
                    let first = layouts.next();
                    if layouts.any(|l| Some(l) != first) {
                        return Err(invalid("histogram mixes class and bin layouts"));
                    }
                    lookup.classes = matches!(
                        first,
                        Some(HistogramLayout::Object | HistogramLayout::ClassRecords)
                    );
                    lookup.text = values.iter().any(Value::is_string);
                    lookup.verbatim = parsed.iter().flatten().all(|h| h.normalized);
                    lookup.histograms = Some(parsed);
                }
                // One that cannot be read only matters when it is asked for.
                Err(e) if shown.is_some() => return Err(e),
                Err(_) => {}
            }
        }
        lookup.columns = columns;
        Ok(lookup)
    }

    pub fn grid(&self) -> GridKind {
        self.grid
    }

    pub fn resolution(&self) -> u8 {
        self.resolution
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// The names of the statistics, in the order [`Self::enrich`] returns them.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|c| c.name.as_str())
    }

    /// The statistics of a point with the given shares (cell, fraction), one value per
    /// column (null where none of its cells has one), and the fraction of the point in
    /// cells of the lookup: `None` for a point with no cells at all.
    pub fn enrich(&self, shares: &[(u64, f64)]) -> Result<(Vec<Value>, Option<f64>)> {
        let present: Vec<(usize, f64)> = shares
            .iter()
            .filter_map(|&(cell, fraction)| self.rows.get(&cell).map(|&row| (row, fraction)))
            .collect();
        let coverage = (!shares.is_empty()).then(|| present.iter().map(|p| p.1).sum());
        // The mix of the cells' histograms, once, for a point in several cells with one.
        let with_histogram: Vec<(usize, f64)> = match &self.histograms {
            Some(h) => present
                .iter()
                .copied()
                .filter(|p| h[p.0].as_ref().is_some_and(|h| !h.shares.is_empty()))
                .collect(),
            None => Vec::new(),
        };
        let mut mix = HistogramMix::default();
        if let Some(histograms) = &self.histograms {
            if with_histogram.len() > 1 || !self.verbatim {
                for &(row, fraction) in &with_histogram {
                    if let Some(h) = &histograms[row] {
                        mix.add(h, fraction)?;
                    }
                }
            }
        }
        let mut out = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            let is_histogram = column.name == HISTOGRAM_COLUMN && self.histograms.is_some();
            let from_histogram = is_histogram
                || self.classes && [MAJORITY_CLASS, MAJORITY_FRACTION].contains(&&*column.name);
            let shares = if from_histogram {
                &with_histogram
            } else {
                &present
            };
            let valued: Vec<(&Value, f64)> = shares
                .iter()
                .map(|&(row, fraction)| (&column.values[row], fraction))
                .filter(|(v, _)| !v.is_null())
                .collect();
            let value = match valued.as_slice() {
                [] => Value::Null,
                [(only, _)] if column.kind != StatKind::Mode && *only == NOT_FINITE => Value::Null,
                [(only, _)] if !is_histogram || self.verbatim => (*only).clone(),
                _ if is_histogram && self.text => mix.to_text().map_or(Value::Null, Value::from),
                _ if is_histogram => mix.to_json(),
                _ if from_histogram => match mix.majority() {
                    None => Value::Null,
                    Some((_, share)) if column.name == MAJORITY_FRACTION => Value::from(share),
                    Some((class, _)) if valued[0].0.is_number() => class
                        .parse::<i64>()
                        .map(Value::from)
                        .or_else(|_| class.parse::<f64>().map(Value::from))
                        .unwrap_or(Value::Null),
                    Some((class, _)) => Value::from(class),
                },
                many => combine(column.kind, many),
            };
            out.push(value);
        }
        Ok((out, coverage))
    }
}

fn combine(kind: StatKind, values: &[(&Value, f64)]) -> Value {
    match kind {
        StatKind::Mode => {
            let mut mix = ModeMix::default();
            for &(value, fraction) in values {
                mix.add(Category(value.clone()), fraction);
            }
            mix.finish().map_or(Value::Null, |c| c.0.clone())
        }
        StatKind::Mean | StatKind::MeanF32 => {
            let mut mix = MeanMix::default();
            for (value, fraction) in values {
                mix.add(value.as_f64().unwrap_or(f64::NAN), *fraction);
            }
            let mean = mix.finish();
            Value::from(match kind {
                StatKind::MeanF32 => mean.map(|v| f64::from(v as f32)),
                _ => mean,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn column(name: &str, kind: StatKind, values: Value) -> StatColumn {
        StatColumn {
            name: name.into(),
            kind,
            values: values.as_array().unwrap().clone(),
        }
    }

    #[test]
    fn a_mean_that_is_no_number_is_not_left_out() {
        let values = json!([10.0, NOT_FINITE, null]);
        let columns = vec![column("mean", StatKind::Mean, values)];
        let lookup = CellLookup::new(GridKind::H3, 5, &[1, 2, 3], columns, None).unwrap();
        let mean = |shares: &[(u64, f64)]| lookup.enrich(shares).unwrap().0.remove(0);
        assert_eq!(mean(&[(1, 0.5), (3, 0.5)]), 10.0);
        assert_eq!(mean(&[(1, 0.5), (2, 0.5)]), Value::Null);
        assert_eq!(mean(&[(2, 1.0)]), Value::Null);
    }

    #[test]
    fn statistics_combine_by_fraction() {
        let lookup = CellLookup::new(
            GridKind::H3,
            5,
            &[1, 2, 3],
            vec![
                column("mean", StatKind::Mean, json!([10.0, 20.0, null])),
                column("count", StatKind::Mode, json!([7, 5, 5])),
                column("name", StatKind::Mode, json!(["b", "a", null])),
                column(
                    "histogram",
                    StatKind::Mode,
                    json!([r#"{"9": 0.5, "10": 0.5}"#, r#"{"10": 1.0}"#, "{}"]),
                ),
                column("majority_class", StatKind::Mode, json!([9, 10, null])),
                column("majority_fraction", StatKind::Mean, json!([0.5, 1.0, null])),
            ],
            None,
        )
        .unwrap();
        let (one, coverage) = lookup.enrich(&[(1, 1.0)]).unwrap();
        assert_eq!(
            json!(one),
            json!([10.0, 7, "b", r#"{"9": 0.5, "10": 0.5}"#, 9, 0.5])
        );
        assert_eq!(coverage, Some(1.0));
        let (mixed, coverage) = lookup
            .enrich(&[(1, 0.25), (2, 0.25), (3, 0.25), (4, 0.25)])
            .unwrap();
        // Tied names go to the smaller; 5 holds in two cells; the empty histogram counts
        // for coverage only.
        assert_eq!(
            json!(mixed),
            json!([15.0, 5, "a", r#"{"9": 0.2500, "10": 0.7500}"#, 10, 0.75])
        );
        assert_eq!(coverage, Some(0.75));
        let (none, coverage) = lookup.enrich(&[(4, 1.0)]).unwrap();
        assert!(none.iter().all(Value::is_null));
        assert_eq!(coverage, Some(0.0));
        assert_eq!(lookup.enrich(&[]).unwrap().1, None);
    }

    #[test]
    fn histograms_read_in_every_layout() {
        let counts = Histogram::parse(r#"{"1": 3, "2": 1, "3": null}"#).unwrap();
        assert!(!counts.normalized);
        assert_eq!(counts.shares[0], (HistogramKey::Class("1".into()), 0.75));
        for (text, want) in [
            (
                "[[0.0, 10.0, 1.0], [10.0, 20.0, 3.0]]",
                "[[0.0, 10.0, 0.25], [10.0, 20.0, 0.75]]",
            ),
            (r#"{"x": 1, "2": 1}"#, r#"{"2": 0.5000, "x": 0.5000}"#),
        ] {
            let mut mix = HistogramMix::default();
            mix.add(&Histogram::parse(text).unwrap(), 0.5).unwrap();
            assert_eq!(mix.to_text().unwrap(), want);
        }
        let records = json!([{"class": 4, "weight": 2}, {"class": 11, "weight": 6}]);
        let mut mix = HistogramMix::default();
        mix.add(&Histogram::from_json(&records).unwrap(), 1.0)
            .unwrap();
        assert_eq!(mix.majority(), Some(("11", 0.75)));
        assert_eq!(
            mix.to_json(),
            json!([{"class": 4, "weight": 0.25}, {"class": 11, "weight": 0.75}])
        );
        let bins = Histogram::parse("[[0, 1, 1]]").unwrap();
        assert!(mix.add(&bins, 1.0).is_err());
        for bad in [
            "3",
            "[1]",
            "[[1, 2]]",
            r#"{"1": -1}"#,
            "nope",
            r#"[{"class": 1}]"#,
        ] {
            assert!(Histogram::parse(bad).is_err(), "{bad}");
        }
        assert!(Histogram::parse("{}").unwrap().shares.is_empty());
    }

    #[test]
    fn mixes_merge_like_one_pass() {
        let parts = [(3.0, 0.2), (5.0, 0.3), (9.0, 0.5)];
        let mut whole = MeanMix::default();
        let (mut a, mut b) = (MeanMix::default(), MeanMix::default());
        for (i, (v, f)) in parts.into_iter().enumerate() {
            whole.add(v, f);
            if i == 0 { &mut a } else { &mut b }.add(v, f);
        }
        a.merge(&b);
        assert!((a.finish().unwrap() - whole.finish().unwrap()).abs() < 1e-15);
        let mut lone = MeanMix::default();
        lone.merge(&{
            let mut m = MeanMix::default();
            m.add(0.1, 0.3);
            m
        });
        assert_eq!(lone.finish(), Some(0.1));
        lone.add(1.0, 0.0);
        assert_eq!(lone.finish(), Some(0.1));
        let mut mode = ModeMix::default();
        mode.add("b", 0.5);
        let mut other = ModeMix::default();
        other.add("a", 0.5);
        mode.merge(&other);
        assert_eq!(mode.finish(), Some(&"a"));
        assert!(CellLookup::new(GridKind::H3, 1, &[1, 1], vec![], None).is_err());
    }

    #[test]
    fn histogram_mixes_merge_like_one_pass() {
        let histograms = [
            r#"{"1": 0.5, "2": 0.5}"#,
            r#"{"2": 1.0}"#,
            r#"{"2": 0.25, "3": 0.75}"#,
        ]
        .map(|text| Histogram::parse(text).unwrap());
        let fractions = [0.5, 0.25, 0.25];
        let mut whole = HistogramMix::default();
        let (mut a, mut b) = (HistogramMix::default(), HistogramMix::default());
        for (i, (h, f)) in histograms.iter().zip(fractions).enumerate() {
            whole.add(h, f).unwrap();
            if i == 0 { &mut a } else { &mut b }.add(h, f).unwrap();
        }
        // An empty mix changes nothing, on either side.
        a.merge(&HistogramMix::default()).unwrap();
        let mut merged = HistogramMix::default();
        merged.merge(&a).unwrap();
        merged.merge(&b).unwrap();
        assert_eq!(merged, whole);
        assert_eq!(
            merged.to_json(),
            json!({"1": 0.25, "2": 0.5625, "3": 0.1875})
        );
        assert_eq!(merged.majority(), Some(("2", 0.5625)));
        // A share of nothing is not counted.
        merged.add(&histograms[2], 0.0).unwrap();
        merged.add(&histograms[2], f64::NAN).unwrap();
        assert_eq!(merged, whole);

        let mut bins = HistogramMix::default();
        assert!(bins.is_empty() && bins.to_json().is_null());
        for text in ["[[0, 1, 1]]", "[[0, 1, 1], [1, 2, 3]]"] {
            bins.add(&Histogram::parse(text).unwrap(), 0.5).unwrap();
        }
        assert_eq!(
            bins.to_json(),
            json!([[0.0, 1.0, 0.625], [1.0, 2.0, 0.375]])
        );
        assert_eq!(bins.majority(), None);
        assert!(merged.merge(&bins).is_err());
        assert_eq!(merged, whole);
        let records = json!([{"lower": 0, "upper": 1, "weight": 4}]);
        let mut mix = HistogramMix::default();
        mix.add(&Histogram::from_json(&records).unwrap(), 0.5)
            .unwrap();
        assert_eq!(
            mix.to_json(),
            json!([{"lower": 0.0, "upper": 1.0, "weight": 1.0}])
        );
    }

    #[test]
    fn a_histogram_without_weight_counts_for_nothing() {
        let empty = Histogram::parse(r#"{"1": 0, "2": 0}"#).unwrap();
        assert!(empty.shares.is_empty());
        let mut mix = HistogramMix::default();
        mix.add(&empty, 1.0).unwrap();
        assert!(mix.is_empty());
        // Shares written with four decimals still sum to one.
        for (text, normalized) in [
            (r#"{"1": 0.3333, "2": 0.3333, "3": 0.3333}"#, true),
            (r#"{"1": 0.3, "2": 0.3}"#, false),
            (r#"{"1": 1.2}"#, false),
            ("{}", true),
        ] {
            let read = Histogram::parse(text).unwrap();
            assert_eq!(read.normalized, normalized, "{text}");
        }
    }

    #[test]
    fn majorities_come_from_a_histogram_that_is_not_a_column() {
        // Class 2 holds most of neither cell's own majority, but most of the two together.
        let histogram = json!([
            {"1": 0.55, "2": 0.45},
            {"3": 0.55, "2": 0.45}
        ]);
        let histogram = histogram.as_array().unwrap().clone();
        for (name, kind, own, mixed) in [
            ("majority_class", StatKind::Mode, json!([1, 3]), json!(2)),
            (
                "majority_fraction",
                StatKind::Mean,
                json!([0.55, 0.55]),
                json!(0.45),
            ),
        ] {
            let columns = || vec![column(name, kind, own.clone())];
            let with = |histogram| CellLookup::new(GridKind::H3, 5, &[1, 2], columns(), histogram);
            let both = [(1, 0.5), (2, 0.5)];
            let found = with(Some(histogram.clone())).unwrap();
            assert_eq!(
                found.enrich(&both).unwrap().0,
                vec![mixed.clone()],
                "{name}"
            );
            assert_eq!(found.enrich(&[(2, 1.0)]).unwrap().0, vec![own[1].clone()]);
            // Without it, the cells' own values are all there is.
            let plain = with(None).unwrap();
            assert_eq!(
                plain.enrich(&both).unwrap().0,
                vec![own[0].clone()],
                "{name}"
            );
            assert!(with(Some(histogram[1..].to_vec())).is_err());
        }
    }
}
