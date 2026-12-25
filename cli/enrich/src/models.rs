//! The model a run calls: the adapter of the block's model provider.

use std::sync::Arc;
use std::time::Duration;

use clyote_core::destinations::check_identity_host;
use clyote_core::execution::ExecutionError;
use clyote_core::product::env::IDENTITY_HOSTS;
use clyote_enrich::{
    Diagnostic, EnrichBlock, Model, ModelError, ModelErrorKind, ModelRequest, ModelResponse,
    Pricing, Provider, TokenCount,
};
use clyote_gcp_auth::{BigQueryAccessToken, GOOGLE_IDENTITY, GoogleAuthError, GoogleTokenPort};
use reqwest::header::HeaderValue;

use crate::batch::port::BatchPort;
use crate::chat::{ChatConfig, ChatModel};
use crate::vertex::{VertexConfig, VertexModel};

/// What a loopback endpoint gets as its bearer token. A loopback endpoint is a fake server or a
/// local proxy: it never receives an Application Default Credentials token, and the placeholder
/// is no credential.
const LOOPBACK_TOKEN: &str = "enrich-loopback-placeholder";

/// Makes the model of one worker thread.
pub type ModelFactory = dyn Fn() -> Box<dyn Model> + Send + Sync;

struct Placeholder;

impl GoogleTokenPort for Placeholder {
    fn access_token(&mut self, _: Duration) -> Result<BigQueryAccessToken, GoogleAuthError> {
        BigQueryAccessToken::from_value(LOOPBACK_TOKEN)
    }
}

/// A model that refuses every call, for a worker whose model could not be built. The model was
/// built once before the run, so this is not reached unless the settings changed under it.
struct Unavailable;

impl Model for Unavailable {
    fn generate(&mut self, _: &ModelRequest) -> Result<ModelResponse, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }

    fn count_tokens(&mut self, _: &ModelRequest) -> Result<TokenCount, ModelError> {
        Err(ModelError::new(ModelErrorKind::InvalidRequest))
    }
}

fn pricing(block: &EnrichBlock) -> Pricing {
    block.model.pricing.unwrap_or(Pricing {
        input_text: 0.0,
        input_audio: 0.0,
        output: 0.0,
    })
}

fn request_timeout(block: &EnrichBlock) -> Duration {
    Duration::from_secs(u64::from(block.rate.request_timeout_seconds))
}

fn config(block: &EnrichBlock) -> VertexConfig {
    VertexConfig {
        project: block.model.project.clone(),
        location: block.model.location.clone(),
        pricing: pricing(block),
        request_timeout: request_timeout(block),
        allow_inline_audio: block.audio.allow_inline_audio,
    }
}

/// The refusal of a `vertex` block whose `endpoint` is not Google's, not this machine and not
/// named in `CLYOTE_IDENTITY_HOSTS`, so a command stops before it asks for a token:
/// `allow_custom_endpoint` in the document does not send the login of this machine alone. `None`
/// for any other block.
pub(crate) fn refused_host(block: &EnrichBlock) -> Option<Diagnostic> {
    if block.model.provider != Provider::Vertex {
        return None;
    }
    let endpoint = block.model.endpoint.as_deref()?;
    let refused = check_identity_host(GOOGLE_IDENTITY, endpoint, None, "no endpoint").err()?;
    let detail = match &refused {
        ExecutionError::IdentityHostRefused { host, .. } => {
            format!("{host} gets this machine's Google login only with {IDENTITY_HOSTS}={host}")
        }
        other => other.to_string(),
    };
    Some(
        Diagnostic::new(
            "CLY-EXECUTION-IDENTITY-HOST-REFUSED",
            "pipeline",
            "/enrich/model/endpoint",
            "The Google login of this machine is not sent to a host that only the document names. No model was called.",
        )
        .with_detail(detail),
    )
}

/// The refusal of a block whose model key cannot be read, so a command stops before it calls
/// anyone. It names the variable or the reference, never a value. `None` when the block names no
/// key, or the key is there.
pub(crate) fn unreadable_key(block: &EnrichBlock) -> Option<Diagnostic> {
    let reference = block.model.api_key_secret.as_deref()?;
    let key = crate::chat::read_key(reference, request_timeout(block));
    if let Some(key) = key.as_deref().map(str::trim)
        && !key.is_empty()
    {
        // The key goes in a header of every call, so one that no header carries stops here.
        if HeaderValue::from_str(&format!("Bearer {key}")).is_ok() {
            return None;
        }
        return Some(
            Diagnostic::new(
                "CLY-SECRET-BACKEND-UNAVAILABLE",
                "pipeline",
                "/enrich/model/api_key_secret",
                "The key of the model endpoint holds a character that a header cannot carry: copy it again as the server gave it. No model was called.",
            )
            .with_detail(format!("the key that {reference} names")),
        );
    }
    let detail = match reference.strip_prefix("env:") {
        Some(name) => format!("the environment variable {name} has no value"),
        None => format!("{reference} cannot be read"),
    };
    Some(
        Diagnostic::new(
            "CLY-SECRET-BACKEND-UNAVAILABLE",
            "pipeline",
            "/enrich/model/api_key_secret",
            "The key of the model endpoint cannot be read: set the variable this key names. No model was called.",
        )
        .with_detail(detail),
    )
}

fn build(block: &EnrichBlock) -> Result<Box<dyn Model>, ModelError> {
    match block.model.provider {
        Provider::Vertex => build_vertex(block),
        Provider::ChatCompletions | Provider::Ollama => {
            chat_model(block).map(|model| Box::new(model) as _)
        }
    }
}

/// The client of a `chat_completions` or `ollama` block.
pub(crate) fn chat_model(block: &EnrichBlock) -> Result<ChatModel, ModelError> {
    ChatModel::new(ChatConfig {
        endpoint: block.model.endpoint.clone().unwrap_or_default(),
        api_key_secret: block.model.api_key_secret.clone(),
        pricing: pricing(block),
        request_timeout: request_timeout(block),
        allow_private_http: block.model.allow_private_http,
        ollama: block.model.provider == Provider::Ollama,
    })
}

fn build_vertex(block: &EnrichBlock) -> Result<Box<dyn Model>, ModelError> {
    let config = config(block);
    let endpoint = block.model.endpoint.as_deref();
    match endpoint.filter(|endpoint| clyote_gcp_auth::loopback_endpoint(endpoint).is_some()) {
        Some(endpoint) => {
            VertexModel::loopback(endpoint, config, Placeholder).map(|m| Box::new(m) as _)
        }
        None => VertexModel::with_endpoint(config, endpoint, block.model.allow_custom_endpoint)
            .map(|m| Box::new(m) as _),
    }
}

/// The factory of the block's model, after one model was built to check the settings.
pub fn factory(block: &EnrichBlock) -> Result<Arc<ModelFactory>, ModelError> {
    build(block)?;
    let block = block.clone();
    Ok(Arc::new(move || {
        build(&block).unwrap_or_else(|_| Box::new(Unavailable))
    }))
}

/// The batch job API of the block's model: the same Vertex settings, token and client as the model.
pub fn batch_port(block: &EnrichBlock) -> Result<Box<dyn BatchPort>, ModelError> {
    if block.model.provider != Provider::Vertex {
        return Err(ModelError::new(ModelErrorKind::InvalidRequest));
    }
    let config = config(block);
    let endpoint = block.model.endpoint.as_deref();
    match endpoint.filter(|endpoint| clyote_gcp_auth::loopback_endpoint(endpoint).is_some()) {
        Some(endpoint) => {
            VertexModel::loopback(endpoint, config, Placeholder).map(|m| Box::new(m) as _)
        }
        None => VertexModel::with_endpoint(config, endpoint, block.model.allow_custom_endpoint)
            .map(|m| Box::new(m) as _),
    }
}
