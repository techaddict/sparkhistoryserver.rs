//! The query part of a request. A bad value gives 404, as in Spark's web framework.
use crate::response::{Failure, not_found};
use std::str::FromStr;

pub struct Query(Vec<(String, String)>);

impl Query {
    pub fn parse(text: &str) -> Self {
        Self(form_urlencoded::parse(text.as_bytes()).into_owned().collect())
    }

    pub fn first(&self, name: &str) -> Option<&str> {
        self.0.iter().find(|(key, _)| key == name).map(|(_, value)| value.as_str())
    }

    pub fn flag(&self, name: &str, default: bool) -> bool {
        self.first(name).map_or(default, |value| value.eq_ignore_ascii_case("true"))
    }

    pub fn number<T: FromStr>(&self, name: &str) -> Result<Option<T>, Failure> {
        self.first(name).map(|value| value.parse().map_err(|_| not_found(""))).transpose()
    }

    /// Every value of a parameter that takes one of `allowed`, in any case. Gives them as in
    /// `allowed`.
    pub fn choices(
        &self,
        name: &str,
        allowed: &[&'static str],
    ) -> Result<Vec<&'static str>, Failure> {
        let values = self.0.iter().filter(|(key, _)| key == name);
        values
            .map(|(_, value)| {
                let found = allowed.iter().find(|known| known.eq_ignore_ascii_case(value));
                found.copied().ok_or_else(|| not_found(""))
            })
            .collect()
    }
}
