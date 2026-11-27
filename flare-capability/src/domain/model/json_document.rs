//! A JSON document this context carries without interpreting its shape: a plugin's configuration
//! (its manifest schema owns the shape) or a plugin call's payload. Kept as compact JSON text;
//! read it with [`JsonDocument::value`].

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonDocument(String);

impl JsonDocument {
    /// `{}`.
    pub fn empty_object() -> Self {
        Self("{}".to_owned())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn value(&self) -> Value {
        // Only built from a `Value`, so the text always parses.
        serde_json::from_str(&self.0).unwrap_or(Value::Null)
    }
}

impl From<&Value> for JsonDocument {
    fn from(value: &Value) -> Self {
        Self(value.to_string())
    }
}

impl From<Value> for JsonDocument {
    fn from(value: Value) -> Self {
        Self::from(&value)
    }
}

impl Serialize for JsonDocument {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.value().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for JsonDocument {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Value::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn round_trips_as_the_json_value_it_holds() {
        let doc = JsonDocument::from(json!({"b": [1, 2], "a": "x"}));
        assert_eq!(doc.value(), json!({"a": "x", "b": [1, 2]}));
        let text = serde_json::to_string(&doc).unwrap();
        assert_eq!(serde_json::from_str::<JsonDocument>(&text).unwrap(), doc);
        assert_eq!(JsonDocument::empty_object().value(), json!({}));
    }
}
