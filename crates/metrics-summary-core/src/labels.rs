use crate::{
    checked_map, checked_text, string_heap_bytes, Source, ValidationError, ValidationLimits,
};
use serde::{Deserialize, Serialize, Serializer};
use std::{collections::BTreeMap, mem::size_of, ops::Index, sync::Arc};

type Entry = (String, String);

/// Shared, immutable label pairs, sorted by key. Clones share the entire allocation.
///
/// Construct from a `BTreeMap` or an array of owned pairs. Use [`Labels::try_from`]
/// with a vector of pairs to reject duplicate keys.
#[derive(Debug, Default, Clone, PartialEq, Eq, Hash, Deserialize)]
#[serde(from = "BTreeMap<String, String>")]
pub struct Labels(Arc<[Entry]>);

impl From<BTreeMap<String, String>> for Labels {
    fn from(map: BTreeMap<String, String>) -> Self {
        Self(map.into_iter().collect())
    }
}

/// Accepts pairs in any order and rejects repeated keys, even for equal values.
impl TryFrom<Vec<Entry>> for Labels {
    type Error = ValidationError;

    fn try_from(mut pairs: Vec<Entry>) -> Result<Self, Self::Error> {
        // The encoder already emits keys in strictly increasing order.
        if !pairs.is_sorted_by(|a, b| a.0 < b.0) {
            pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            if pairs.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                return Err(ValidationError::new("row.labels", "duplicate key"));
            }
        }
        Ok(Self(pairs.into()))
    }
}

impl<const N: usize> From<[Entry; N]> for Labels {
    fn from(values: [Entry; N]) -> Self {
        BTreeMap::from(values).into()
    }
}

impl FromIterator<Entry> for Labels {
    fn from_iter<T: IntoIterator<Item = Entry>>(pairs: T) -> Self {
        BTreeMap::from_iter(pairs).into()
    }
}

impl Serialize for Labels {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
}

impl Index<&str> for Labels {
    type Output = String;

    fn index(&self, key: &str) -> &String {
        self.get(key).expect("missing label")
    }
}

impl Labels {
    /// Returns a new set with one label added or replaced.
    pub fn with(&self, key: String, value: String) -> Self {
        let mut pairs = self.0.to_vec();
        match pairs.binary_search_by(|(k, _)| k.cmp(&key)) {
            Ok(i) => pairs[i].1 = value,
            Err(i) => pairs.insert(i, (key, value)),
        }
        Self(pairs.into())
    }

    /// Returns the number of explicit labels.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns whether no labels were supplied.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Iterates over pairs in key order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&String, &String)> + Clone {
        self.0.iter().map(|(key, value)| (key, value))
    }

    /// Iterates over keys in sorted order.
    pub fn keys(&self) -> impl ExactSizeIterator<Item = &String> + Clone {
        self.0.iter().map(|(key, _)| key)
    }

    /// Looks up an explicit label by key.
    pub fn get(&self, key: &str) -> Option<&String> {
        let index = self.0.binary_search_by(|(k, _)| k.as_str().cmp(key)).ok()?;
        Some(&self.0[index].1)
    }

    /// Returns whether the label is explicitly present.
    pub fn contains_key(&self, key: &str) -> bool {
        self.get(key).is_some()
    }

    pub(super) fn heap_bytes(&self) -> usize {
        // Charge all references independently, including the Arc allocation.
        let bytes = (2 * size_of::<usize>() + 32)
            .saturating_add(self.len().saturating_mul(size_of::<Entry>()));
        self.iter().fold(bytes, |total, (key, value)| {
            total
                .saturating_add(string_heap_bytes(key))
                .saturating_add(string_heap_bytes(value))
        })
    }

    pub(super) fn validate(&self, limits: &ValidationLimits) -> Result<(), ValidationError> {
        checked_map(
            "row.labels",
            self.iter(),
            limits.max_labels,
            limits.max_label_key_bytes,
            limits.max_label_value_bytes,
        )?;
        if self.keys().any(|key| key.chars().any(char::is_control)) {
            return Err(ValidationError::new(
                "row.labels",
                "label keys must not contain control characters",
            ));
        }
        Ok(())
    }

    pub(super) fn effective<'a>(
        &'a self,
        source: &'a Source,
        limits: &ValidationLimits,
    ) -> Result<Effective<'a>, ValidationError> {
        let (before, host, rest) = split(&self.0, "host");
        let (middle, instance, after) = split(rest, "instance");
        let count = self
            .len()
            .saturating_add(usize::from(host.is_none()))
            .saturating_add(usize::from(instance.is_none()));
        if count > limits.max_labels {
            return Err(ValidationError::new(
                "row.labels",
                "entry count including default labels exceeds limit",
            ));
        }
        let host = host.unwrap_or(&source.hostname);
        let instance = instance.unwrap_or(&source.instance);
        for (name, value) in [("host", host), ("instance", instance)] {
            checked_text("row.labels.key", name, limits.max_label_key_bytes, true)?;
            checked_text(
                "row.labels.value",
                value,
                limits.max_label_value_bytes,
                name == "host",
            )?;
        }
        Ok(Effective {
            host,
            instance,
            other: [before, middle, after],
        })
    }
}

// Splitting at both default keys gives the same identity for inherited and
// explicit defaults. All other labels stay borrowed, including empty values.
#[derive(Hash, PartialEq, Eq)]
pub(super) struct Effective<'a> {
    host: &'a str,
    instance: &'a str,
    other: [&'a [Entry]; 3],
}

fn split<'a>(entries: &'a [Entry], key: &str) -> (&'a [Entry], Option<&'a str>, &'a [Entry]) {
    match entries.binary_search_by(|(k, _)| k.as_str().cmp(key)) {
        Ok(i) => (&entries[..i], Some(&entries[i].1), &entries[i + 1..]),
        Err(i) => (&entries[..i], None, &entries[i..]),
    }
}

/// Preserves explicit labels and fills missing `host` and `instance` from the source.
/// Rejects invalid source metadata, empty hosts, invalid keys, and count or text
/// limits exceeded after inheritance. An already complete set is shared.
pub fn effective_labels(
    source: &Source,
    labels: &Labels,
    limits: &ValidationLimits,
) -> Result<Labels, ValidationError> {
    source.validate(limits)?;
    labels.validate(limits)?;
    let effective = labels.effective(source, limits)?;
    if labels.contains_key("host") && labels.contains_key("instance") {
        return Ok(labels.clone());
    }
    let [before, middle, after] = effective.other;
    Ok(Labels(
        before
            .iter()
            .cloned()
            .chain([("host".into(), effective.host.into())])
            .chain(middle.iter().cloned())
            .chain([("instance".into(), effective.instance.into())])
            .chain(after.iter().cloned())
            .collect(),
    ))
}
