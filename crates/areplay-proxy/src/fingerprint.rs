use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

/// Hash the request method, target, and body, ignoring JSON formatting and object key order.
pub fn compute_request_fingerprint(method: &str, path_and_query: &str, body: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(method);
    hash.update(b"\n");
    hash.update(path_and_query);
    hash.update(b"\n");
    match serde_json::from_slice(body) {
        Ok(value) => hash.update(canonicalize(value).to_string()),
        Err(_) => hash.update(body),
    }
    hex::encode(hash.finalize())
}

fn canonicalize(value: Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut entries: Vec<_> = object.into_iter().collect();
            entries.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
            Value::Object(
                entries
                    .into_iter()
                    .map(|(key, value)| (key, canonicalize(value)))
                    .collect::<Map<_, _>>(),
            )
        }
        Value::Array(array) => Value::Array(array.into_iter().map(canonicalize).collect()),
        value => value,
    }
}
