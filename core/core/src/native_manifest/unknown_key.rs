//! Which key a refusal of the manifest schema is about, when what is wrong is that the manifest
//! has no such key there.
use jsonschema::ValidationError;
use jsonschema::error::ValidationErrorKind;

use crate::documents::pointer_segment;

/// The path of the unknown key `error` is about, at any depth, or nothing when the error is
/// about something else.
pub(super) fn unknown_key(error: &ValidationError<'_>) -> Option<String> {
    match error.kind() {
        ValidationErrorKind::AdditionalProperties { .. } => unknown_keys(error).into_iter().next(),
        ValidationErrorKind::AnyOf { context } | ValidationErrorKind::OneOfNotValid { context } => {
            in_union(error.instance_path().as_str(), context)
        }
        _ => None,
    }
}

/// The unknown key of a place that takes one of several shapes, one branch of errors per shape.
fn in_union(place: &str, branches: &[Vec<ValidationError<'static>>]) -> Option<String> {
    // A branch that wants another kind of value there says nothing about its keys.
    let shaped: Vec<_> = branches
        .iter()
        .filter(|errors| {
            !errors.iter().any(|error| {
                error.instance_path().as_str() == place
                    && matches!(
                        error.kind(),
                        ValidationErrorKind::Type { .. }
                            | ValidationErrorKind::Constant { .. }
                            | ValidationErrorKind::Enum { .. }
                    )
            })
        })
        .collect();
    // The value is one shape but for keys that shape does not have: of several such shapes, the
    // one that lacks the fewest.
    let nearest = shaped
        .iter()
        .filter(|errors| errors.iter().all(|error| unknown_key(error).is_some()))
        .map(|errors| errors.iter().flat_map(unknown_keys).collect::<Vec<_>>())
        .filter(|keys| !keys.is_empty())
        .min_by_key(Vec::len);
    if let Some(keys) = nearest {
        return keys.into_iter().next();
    }
    // Else a key that none of the shapes has.
    let (first, rest) = shaped.split_first()?;
    let rest: Vec<Vec<String>> = rest
        .iter()
        .map(|errors| errors.iter().flat_map(unknown_keys).collect())
        .collect();
    first
        .iter()
        .flat_map(unknown_keys)
        .find(|key| rest.iter().all(|keys| keys.contains(key)))
}

/// Every unknown key `error` reports.
fn unknown_keys(error: &ValidationError<'_>) -> Vec<String> {
    match error.kind() {
        ValidationErrorKind::AdditionalProperties { unexpected } => unexpected
            .iter()
            .map(|key| format!("{}/{}", error.instance_path(), pointer_segment(key)))
            .collect(),
        _ => unknown_key(error).into_iter().collect(),
    }
}
