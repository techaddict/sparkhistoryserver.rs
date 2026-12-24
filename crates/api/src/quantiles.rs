//! Quantiles, picked the way Spark picks them: no value in between, always one of the readings.
use crate::response::{Failure, bad_request};
use serde::{Serialize, Serializer};

/// Java writes a missing number as the text `NaN`, which JSON has no number for.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Double(pub f64);

impl Serialize for Double {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self.0.is_nan() {
            true => serializer.serialize_str("NaN"),
            false => serializer.serialize_f64(self.0),
        }
    }
}

pub type Doubles = Vec<Double>;

/// Reads `0.25,0.5` and sorts it.
pub fn parse(text: &str) -> Result<Vec<f64>, Failure> {
    let mut quantiles = Vec::new();
    for part in text.trim_end_matches(',').split(',') {
        let quantile = part.trim().parse().map_err(|_| {
            let message = "Bad value for parameter \"quantiles\".  Expected a double, got";
            bad_request(format!("{message} \"{part}\""))
        })?;
        quantiles.push(quantile);
    }
    quantiles.sort_by(f64::total_cmp);
    Ok(quantiles)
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
