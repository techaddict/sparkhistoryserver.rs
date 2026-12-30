//! Accumulators in a task or stage. Only the ones the user made are kept, as in Spark's UI.
use serde::de::{SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;
use shs_format::proto::AccumulableInfo;
use std::borrow::Cow;

#[derive(Debug, Default, Clone)]
pub struct Accumulables {
    pub user: Vec<AccumulableInfo>,
    /// The new value of each, for the metrics of SQL queries. `None` when it is not a number.
    pub updates: Vec<(i64, Option<i64>)>,
    /// How many the log has, with Spark's own.
    pub total: usize,
}

/// Borrows from the log where it can. An `Option<Cow<str>>` would always copy.
#[derive(Deserialize)]
struct Text<'a>(#[serde(borrow)] Cow<'a, str>);

#[derive(Deserialize)]
struct Raw<'a> {
    #[serde(rename = "ID")]
    id: i64,
    #[serde(rename = "Name", borrow)]
    name: Option<Text<'a>>,
    #[serde(rename = "Update", borrow)]
    update: Option<&'a RawValue>,
    #[serde(rename = "Value", borrow)]
    value: Option<&'a RawValue>,
    #[serde(rename = "Internal")]
    internal: Option<bool>,
    #[serde(rename = "Metadata", borrow)]
    metadata: Option<Text<'a>>,
}

impl<'de> Deserialize<'de> for Accumulables {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct List;
        impl<'de> Visitor<'de> for List {
            type Value = Accumulables;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a list of accumulables")
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(Accumulables::default())
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut list = Accumulables::default();
                while let Some(raw) = seq.next_element::<Raw>()? {
                    list.total += 1;
                    let internal = |name: &Text| name.0.starts_with("internal.metrics.");
                    if let Some(update) =
                        raw.update.filter(|_| !raw.name.as_ref().is_some_and(internal))
                    {
                        list.updates.push((raw.id, text(update).parse().ok()));
                    }
                    // Spark reads a list in one of its own metrics, and shows an empty one as this.
                    let own = raw.name.as_ref().is_some_and(internal);
                    let text = |value: &RawValue| match value.get() {
                        "[]" if own => "[]".into(),
                        _ => text(value).into_owned(),
                    };
                    if raw.internal != Some(true) && raw.metadata.is_none_or(|m| m.0 != "sql") {
                        list.user.push(AccumulableInfo {
                            id: raw.id,
                            name: raw.name.map(|name| name.0.into_owned()),
                            update: raw.update.map(text),
                            value: raw.value.map(text),
                        });
                    }
                }
                Ok(list)
            }
        }
        deserializer.deserialize_any(List)
    }
}

/// The value as Jackson's `asText` gives it. Spark writes user values as strings.
fn text(value: &RawValue) -> Cow<'_, str> {
    match value.get().as_bytes().first() {
        Some(b'"') => {
            serde_json::from_str(value.get()).map_or(Cow::Borrowed(""), |text: Text| text.0)
        }
        Some(b'[' | b'{') => Cow::Borrowed(""),
        _ => Cow::Borrowed(value.get()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_list_shows_only_in_sparks_own_metrics() {
        let list = r#"[{"ID":1,"Name":"internal.metrics.ids","Update":[],"Value":[]},
            {"ID":2,"Name":"mine","Update":[],"Value":"[]"},{"ID":3,"Update":[]}]"#;
        let list: Accumulables = serde_json::from_str(list).unwrap();
        let found: Vec<_> = list
            .user
            .iter()
            .map(|one| (one.id, one.update.as_deref(), one.value.as_deref()))
            .collect();
        let expected =
            [(1, Some("[]"), Some("[]")), (2, Some(""), Some("[]")), (3, Some(""), None)];
        assert_eq!(found, expected);
    }
}
