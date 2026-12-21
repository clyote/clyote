//! Bind an explicit stream write policy without changing mapper identities.
use super::{Mapper, MappingConfigError, schema_document_identity};
use serde_json::json;

impl Mapper {
    pub(crate) fn with_stream_write_mode(mut self, mode: &str) -> Result<Self, MappingConfigError> {
        let document = json!({
            "mapping_policy": self.identity_document["mapping_policy"],
            "base_output": self.identity_document,
            "stream_write_mode": {"policy":"clyote-stream-write-mode-v1", "mode":mode},
        });
        self.schema_identity = schema_document_identity(&document).ok_or(MappingConfigError {
            code: "CLY-PIPELINE-STREAM-POLICY-INVALID",
            path: "/stream_overrides",
            message: "The stream write policy cannot be represented in the output identity.",
        })?;
        self.identity_document = document;
        Ok(self)
    }
}
