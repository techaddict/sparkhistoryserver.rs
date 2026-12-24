//! Quantiles, picked the way Spark picks them: no value in between, always one of the readings.
use crate::response::{Failure, bad_request};
use serde::{Serialize, Serializer};

/// Java writes `NaN` and the infinities as text, because JSON has no numbers for them.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Double(pub f64);

impl Serialize for Double {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0 {
            value if value.is_nan() => serializer.serialize_str("NaN"),
            f64::INFINITY => serializer.serialize_str("Infinity"),
            f64::NEG_INFINITY => serializer.serialize_str("-Infinity"),
            value => serializer.serialize_f64(value),
        }
    }
}

pub type Doubles = Vec<Double>;

/// Reads `0.25,0.5` and sorts it.
pub fn parse(text: &str) -> Result<Vec<f64>, Failure> {
    let mut quantiles = Vec::new();
    let parts = text.trim_end_matches(',');
    if parts.is_empty() && !text.is_empty() {
        return Ok(quantiles);
    }
    for part in parts.split(',') {
        let quantile = double(part.trim()).ok_or_else(|| {
            let message = "Bad value for parameter \"quantiles\".  Expected a double, got";
            bad_request(format!("{message} \"{part}\""))
        })?;
        quantiles.push(quantile);
    }
    quantiles.sort_by(f64::total_cmp);
    Ok(quantiles)
}

/// Reads a number as Java does, which takes a type letter and only these names.
fn double(text: &str) -> Option<f64> {
    match text.trim_start_matches(['+', '-']) {
        "NaN" | "Infinity" => text.parse().ok(),
        name if name.starts_with(|c: char| c.is_ascii_alphabetic()) => None,
        _ => text.strip_suffix(['f', 'F', 'd', 'D']).unwrap_or(text).parse().ok(),
    }
}

pub fn doubles(values: &[f64]) -> Doubles {
    values.iter().copied().map(Double).collect()
}

/// The positions to read in a sorted list of `count` values.
pub fn positions(quantiles: &[f64], count: usize) -> Vec<usize> {
    quantiles.iter().map(|q| ((q * count as f64) as usize).min(count - 1)).collect()
}

/// Sorts `values` and reads the positions. A position past the end gives `NaN`.
pub fn pick(mut values: Vec<i64>, positions: &[usize]) -> Doubles {
    values.sort_unstable();
    let value = |position: &usize| values.get(*position).map_or(f64::NAN, |value| *value as f64);
    positions.iter().map(value).map(Double).collect()
}
