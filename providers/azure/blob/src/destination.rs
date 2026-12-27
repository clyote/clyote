//! Azure Blob Storage registration around the core's shared immutable-object rules. The container
//! is the namespace, and the account, endpoint, authorization and secret are read by
//! [`AzureBlobConfig`](crate::config::AzureBlobConfig).
use crate::config::{AZURE_FIELDS, AzureBlobConfig, EXCLUDED_OBJECT_FIELDS, valid_container_name};
use clyote_core::Diagnostic;
use clyote_core::destinations::{
    DestinationContract, DestinationFlags, DestinationOperation, DestinationRegistration,
    LoadedDestination, OBJECT_DESTINATION_FIELDS, OBJECT_REPARTITION_CAPABILITIES,
    ObjectDestinationContract, OperationCapabilities, RegistrationError, RepartitionCapabilities,
    StorageRequirements, StreamSelection,
};
use clyote_core::execution::ExecutionError;
use serde_json::{Value, json};
use std::sync::Arc;

/// The destination type name of this destination.
pub const AZURE_BLOB_DESTINATION_TYPE: &str = "azure_blob";
/// The commit protocol is the Cloud Storage one. The destination lands no raw files: it has no file
/// sinks, so a `layout` that copies files is not offered.
const FLAGS: DestinationFlags = DestinationFlags {
    retries_expired_runs: true,
    skip_previous_object_reads: false,
    accepts_files: false,
};
const OBJECT: ObjectDestinationContract =
    ObjectDestinationContract::new(AZURE_BLOB_DESTINATION_TYPE)
        .with_namespace_field("container")
        .with_uri_prefix("azure-blob://");

/// Register the Azure Blob Storage destination through the same boundary as the other adapters.
///
/// # Errors
/// Returns registry conflicts; repeated registration is idempotent.
pub fn register_azure_blob() -> Result<(), RegistrationError> {
    clyote_core::destinations::register(DestinationRegistration {
        destination_type: AZURE_BLOB_DESTINATION_TYPE,
        contract: Arc::new(AzureBlobDestinationContract),
        flags: FLAGS,
        terminal_records: None,
    })
    .map(|_| ())
}

/// The contract of an `azure_blob` destination.
pub struct AzureBlobDestinationContract;

impl DestinationContract for AzureBlobDestinationContract {
    fn supports_control_store(&self) -> bool {
        true
    }

    fn publishes_data_folders(&self) -> bool {
        true
    }

    /// The control records lie in the destination's container under its prefix, where the run
    /// writes them, reached through the same client settings, secret and egress rule as the run.
    fn open_control(
        &self,
        request: clyote_core::destinations::ControlRequest<'_>,
    ) -> Result<
        Option<clyote_core::destinations::ControlHandle>,
        clyote_core::destinations::ControlOpenError,
    > {
        use clyote_core::destinations::{ControlHandle, ControlOpenError};
        let destination = request
            .loaded
            .plan
            .destination()
            .ok_or(ControlOpenError::Invalid("destination_invalid"))?;
        let document: Value = serde_json::from_slice(&request.loaded.destination_bytes)
            .map_err(|_| ControlOpenError::Invalid("CLY-DESTINATION-CONFIG-INVALID"))?;
        let config = crate::AzureBlobConfig::parse(&document)
            .map_err(|_| ControlOpenError::Invalid("CLY-DESTINATION-CONFIG-INVALID"))?;
        let secret = match config.secret_reference() {
            None => None,
            Some(reference) => Some(
                request
                    .secrets
                    .access(reference, std::time::Duration::from_secs(30))
                    .map_err(|_| ControlOpenError::Invalid("secret_unavailable"))?
                    .value,
            ),
        };
        let client = config
            .build_client(secret.as_deref(), clyote_http::current_egress_policy)
            .map_err(|error| match error {
                ExecutionError::IdentityHostRefused { .. } => {
                    ControlOpenError::Invalid(error.code())
                }
                _ => ControlOpenError::Unavailable,
            })?;
        let declared = clyote_core::destinations::declared_control(
            &request.loaded.pipeline_id,
            AZURE_BLOB_DESTINATION_TYPE,
            &request.loaded.destination_bytes,
            request.secrets,
            request.access,
        )
        .map_err(ControlOpenError::of_code)?;
        let store = crate::ObjectStore::new(destination.bucket.clone(), client)
            .in_prefix(&destination.prefix)
            .with_declared_control(declared);
        remember_destination_prefix(&request.loaded.pipeline_id, &destination.prefix);
        let location = store.control_location();
        Ok(Some(ControlHandle::new(store, location)))
    }
    fn takes_control_block(&self) -> bool {
        true
    }
    fn storage_requirements(&self) -> StorageRequirements {
        OBJECT.storage_requirements()
    }
    fn valid_data_storage(&self, namespace: &str) -> bool {
        valid_container_name(namespace)
    }
    /// A control record's URI names its object under the hidden root of the destination without a
    /// prefix. Any other path is its own name.
    fn object_uri(&self, namespace: &str, path: &str) -> Option<String> {
        OBJECT.object_uri(
            namespace,
            &clyote_core::commit::hidden_area::control_object_name(
                &clyote_core::commit::hidden_area::hidden_root(""),
                path,
            ),
        )
    }
    fn capabilities(&self, operation: DestinationOperation) -> Option<OperationCapabilities> {
        OBJECT.capabilities(operation)
    }
    fn repartition_capabilities(&self) -> Option<RepartitionCapabilities> {
        Some(OBJECT_REPARTITION_CAPABILITIES)
    }
    fn specification(&self) -> Option<Value> {
        let mut spec = OBJECT.specification()?;
        let schema = &mut spec["connection_specification"];
        // The specification offers only what `allowed_fields` accepts.
        for field in EXCLUDED_OBJECT_FIELDS {
            if let Some(properties) = schema["properties"].as_object_mut() {
                properties.remove(*field);
            }
        }
        schema["properties"]["container"] = json!({
            "type": "string", "minLength": 3, "maxLength": 63,
            "description": "Azure Blob Storage container name: lowercase letters, digits and single hyphens, starting and ending with a letter or digit."
        });
        schema["properties"]["account"] = json!({
            "type": "string", "pattern": "^[a-z0-9]{3,24}$",
            "description": "Storage account name. The public endpoint is https://<account>.blob.core.windows.net unless endpoint is set."
        });
        schema["properties"]["endpoint"] = json!({
            "type": "string",
            "description": "Optional custom endpoint origin, for an emulator or a private endpoint. The account is then the first path segment. Plain http is accepted only for a loopback address with allow_insecure_loopback."
        });
        schema["properties"]["allow_insecure_loopback"] = json!({
            "type": "boolean", "default": false,
            "description": "Allow plain http for a loopback endpoint. Only for a local emulator; it is off when absent."
        });
        schema["properties"]["auth"] = json!({
            "type": "string",
            "enum": ["shared_key", "sas", "workload_identity", "managed_identity"],
            "default": "shared_key",
            "description": "shared_key: the account key from secret. sas: a shared access signature query from secret. workload_identity: Microsoft Entra ID through the federated token file of Kubernetes workload identity. managed_identity: Microsoft Entra ID through the instance metadata service."
        });
        schema["properties"]["secret"] = json!({
            "type": "string", "secret": true,
            "description": "Secret holding the account key (shared_key) or of the signature query (sas). Not used by the identity methods."
        });
        schema["properties"]["client_id"] = json!({
            "type": "string",
            "description": "managed_identity only: the client ID of a user-assigned identity. Absent for the system-assigned identity."
        });
        if let Some(required) = schema["required"].as_array_mut() {
            required.retain(|field| field != "bucket");
            for field in ["container", "account"] {
                if !required.iter().any(|name| name == field) {
                    required.push(json!(field));
                }
            }
        }
        // The two methods that sign with a secret need it; `auth` absent is `shared_key`.
        if let Some(rules) = schema["allOf"].as_array_mut() {
            rules.push(json!({
                "if": {"properties": {"auth": {"enum": ["shared_key", "sas"]}}},
                "then": {"required": ["secret"]}
            }));
        }
        clyote_core::destinations::specify_control(&mut schema["properties"]);
        Some(spec)
    }
    /// The object fields without `bucket` and `raw_path`, plus this destination's own fields. The
    /// container replaces the bucket as the namespace.
    fn allowed_fields(&self) -> &'static [&'static str] {
        static FIELDS: std::sync::OnceLock<Vec<&'static str>> = std::sync::OnceLock::new();
        FIELDS
            .get_or_init(|| {
                OBJECT_DESTINATION_FIELDS
                    .iter()
                    .copied()
                    .filter(|field| !EXCLUDED_OBJECT_FIELDS.contains(field))
                    .chain(AZURE_FIELDS.iter().copied())
                    .chain([
                        clyote_core::destinations::CONTROL_FIELD,
                        clyote_core::destinations::CONTROL_SECRET_FIELD,
                    ])
                    .collect()
            })
            .as_slice()
    }
    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let mut errors = OBJECT.validate(destination, streams);
        for error in &mut errors {
            match error.code {
                "CLY-DESTINATION-BUCKET-REQUIRED" => {
                    error.message = "Azure Blob Storage destination requires a container name."
                }
                "CLY-DESTINATION-BUCKET-INVALID" => {
                    error.message = "Azure Blob Storage container name is invalid."
                }
                "CLY-DESTINATION-PREFIX-INVALID" => {
                    error.message = "Azure Blob Storage prefix must be relative and cannot contain dot-segments or backslashes."
                }
                _ => {}
            }
        }
        if let Err(diagnostic) = AzureBlobConfig::parse(destination)
            && !errors.iter().any(|error| error.path == diagnostic.path)
        {
            errors.push(diagnostic);
        }
        errors
    }
    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        let _config = AzureBlobConfig::parse(destination)?;
        OBJECT.load(destination)
    }
}

/// The destination prefix of each pipeline this process ran or read, by pipeline ID. A run
/// manifest records the container, not its prefix; the manifest URI a run or `status` prints is
/// under the prefix's hidden root, so the process that knows the prefix records it here.
static PREFIXES: std::sync::Mutex<std::collections::BTreeMap<String, String>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

/// Record the destination prefix of `pipeline_id` for the manifest URIs this process prints.
pub fn remember_destination_prefix(pipeline_id: &str, prefix: &str) {
    if let Ok(mut prefixes) = PREFIXES.lock() {
        prefixes.insert(pipeline_id.to_owned(), prefix.to_owned());
    }
}

/// The destination prefix recorded for `pipeline_id`, or none.
pub fn destination_prefix_of(pipeline_id: &str) -> String {
    PREFIXES
        .lock()
        .ok()
        .and_then(|prefixes| prefixes.get(pipeline_id).cloned())
        .unwrap_or_default()
}

/// The URI of a run's manifest object in a container: `azure-blob://<container>/...`. It is a plain
/// projection, so `status` can print it without a client.
pub fn azure_blob_run_manifest_uri(
    container: &str,
    prefix: &str,
    pipeline_id: &str,
    run_id: &str,
) -> String {
    let root = clyote_core::commit::hidden_area::hidden_root(prefix);
    OBJECT
        .object_uri(
            container,
            &clyote_core::commit::hidden_area::control_object_name(
                &root,
                &clyote_core::commit::run_manifest_path(pipeline_id, run_id),
            ),
        )
        .expect("the object contract always represents a namespace and relative path")
}
