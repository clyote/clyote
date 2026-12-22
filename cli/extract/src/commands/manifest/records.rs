//! Where the records of a response are, for every command that writes or completes a manifest.
use serde_json::Value;

/// The usual names of the field that holds the records of a response.
const RECORD_FIELDS: [&str; 8] = [
    "data", "results", "items", "records", "values", "value", "entries", "result",
];

/// The field that holds the records: `Ok(None)` when the response is the records, or one record;
/// `Err` with the fields when more than one could hold them.
pub(crate) fn records_field(body: &Value) -> Result<Option<String>, Vec<String>> {
    let Value::Object(fields) = body else {
        return Ok(None);
    };
    // A response with an id of its own is one record, whatever lists it holds.
    if fields.contains_key("id") {
        return Ok(None);
    }
    let holds_records = |name: &str, value: &Value| {
        value.as_array().is_some_and(|items| {
            if items.is_empty() {
                RECORD_FIELDS.contains(&name)
            } else {
                items.iter().all(Value::is_object)
            }
        })
    };
    let mut found = Vec::new();
    for (name, value) in fields {
        if holds_records(name, value) {
            found.push(name.clone());
        } else if let Value::Object(inner) = value {
            found.extend(
                inner
                    .iter()
                    .filter(|(inner_name, value)| holds_records(inner_name, value))
                    .map(|(inner_name, _)| format!("{name}.{inner_name}")),
            );
        }
    }
    if found.len() < 2 {
        return Ok(found.pop());
    }
    match RECORD_FIELDS
        .iter()
        .find(|usual| found.iter().any(|field| field == **usual))
    {
        Some(usual) => Ok(Some((*usual).to_owned())),
        None => Err(found),
    }
}

/// The value at `path`, a list of object keys.
pub(crate) fn value_at<'a>(body: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(body, |value, key| value.get(key))
}

/// Where the records of a response to `stream` are, and how many it holds: the stream's
/// `records_path`, or else the field that holds them.
pub(crate) fn records_of(stream: &Value, body: &Value) -> (Vec<String>, usize) {
    let declared: Option<Vec<String>> =
        stream
            .get("records_path")
            .and_then(Value::as_array)
            .map(|path| {
                path.iter()
                    .filter_map(Value::as_str)
                    .take_while(|key| *key != "*")
                    .map(str::to_owned)
                    .collect()
            });
    let path = declared.unwrap_or_else(|| match records_field(body) {
        Ok(Some(field)) => field.split('.').map(str::to_owned).collect(),
        _ => Vec::new(),
    });
    let count = match value_at(body, &path) {
        Some(Value::Array(records)) => records.len(),
        Some(Value::Object(_)) => 1,
        _ => 0,
    };
    (path, count)
}
