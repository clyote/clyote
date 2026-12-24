//! A model behind the common chat-completions request: `POST {endpoint}/chat/completions`, with
//! the JSON schema the answer must match. Experimental. Text in, JSON out: no audio, no batch job
//! and no thinking budget, which the block check refuses before a run.
//!
//! The key is a secret reference, read at the first call and sent only to the block's endpoint.
//! Redirects are not followed, a request is never sent twice and no provider text is kept.
//!
//! An answer without `usage` is charged as the estimated input and the whole output the request
//! allows, so no call passes a budget unseen.

use std::io::Read;
use std::time::{Duration, Instant, SystemTime};

use clyote_core::execution::SecretPort;
use clyote_enrich::{
    Charge, Model, ModelError, ModelErrorKind, ModelPart, ModelRequest, ModelResponse, Pricing,
    TokenCount, Usage,
};
use clyote_http::{EgressPolicy, HardenedOptions, hardened_blocking_client};
use clyote_runtime::composition::LazySecrets;
use reqwest::header::{AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, HeaderValue, RETRY_AFTER};
use serde_json::{Value, json};

use crate::vertex::{error_body, http_error, json_schema, response_validator};

const MAX_RESPONSE_BYTES: u64 = 1024 * 1024;
/// The bytes of one token in the local estimate. The request has no call that counts tokens.
const ESTIMATE_BYTES_PER_TOKEN: u64 = 3;
/// How far above half the context Ollama's count of a cut prompt may be: it keeps a few tokens of
/// the start (`num_keep`) on top of the half.
const CUT_MARGIN: u64 = 64;
/// The longest a look at the server's list of models waits.
const LIST_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug)]
pub struct ChatConfig {
    /// The base URL; `/chat/completions` is added to it.
    pub endpoint: String,
    /// The secret reference of the key. None sends no `Authorization`, as a local model needs.
    pub api_key_secret: Option<String>,
    pub pricing: Pricing,
    pub request_timeout: Duration,
    /// Accept plain HTTP to a private network, never with a key.
    pub allow_private_http: bool,
    /// The server is Ollama, which cuts a long prompt without saying so: see [`was_cut`].
    pub ollama: bool,
}

/// Reads the value of a secret reference, or nothing when it cannot be read.
pub type KeyReader = fn(&str, Duration) -> Option<String>;

/// The key from this build's secret backends.
pub(crate) fn read_key(reference: &str, timeout: Duration) -> Option<String> {
    clyote_runtime::composition::register_secret_syntaxes();
    LazySecrets::default()
        .access(reference, timeout)
        .ok()
        .map(|secret| secret.value)
}

pub struct ChatModel {
    config: ChatConfig,
    keys: KeyReader,
    client: Option<reqwest::blocking::Client>,
    authorization: Option<HeaderValue>,
}

impl std::fmt::Debug for ChatModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChatModel").finish_non_exhaustive()
    }
}

impl ChatModel {
    pub fn new(config: ChatConfig) -> Result<Self, ModelError> {
        let accepted = clyote_enrich::is_chat_base(&config.endpoint) || private_http(&config);
        if !accepted || config.request_timeout.is_zero() {
            return Err(ModelError::new(ModelErrorKind::InvalidRequest));
        }
        Ok(Self {
            config,
            keys: read_key,
            client: None,
            authorization: None,
        })
    }

    fn authorization(&mut self) -> Result<Option<HeaderValue>, ModelError> {
        let Some(reference) = &self.config.api_key_secret else {
            return Ok(None);
        };
        if self.authorization.is_none() {
            // Not a refusal by the server: nothing has been sent.
            let unread = || ModelError::new(ModelErrorKind::KeyUnreadable);
            let key = (self.keys)(reference, self.config.request_timeout)
                .filter(|key| !key.trim().is_empty())
                .ok_or_else(unread)?;
            let mut value =
                HeaderValue::from_str(&format!("Bearer {}", key.trim())).map_err(|_| unread())?;
            value.set_sensitive(true);
            self.authorization = Some(value);
        }
        Ok(self.authorization.clone())
    }

    fn client(&mut self) -> Result<&reqwest::blocking::Client, ModelError> {
        let transport = || ModelError::new(ModelErrorKind::Transport);
        if self.client.is_none() {
            // The addresses the client connects to are the ones judged, so a name cannot change
            // between the check and the call. Plain HTTP beyond loopback reaches a private
            // address only. Any other endpoint may be private or public, and is never a cloud
            // metadata or link-local address; one written in the URL is judged here.
            let egress = if private_http(&self.config) {
                EgressPolicy::private_only()
            } else {
                EgressPolicy::metadata_refused()
            };
            if reqwest::Url::parse(&self.config.endpoint)
                .is_ok_and(|url| egress.check_url(&url).is_err())
            {
                return Err(ModelError::new(ModelErrorKind::Unreachable));
            }
            self.client = Some(
                hardened_blocking_client(&HardenedOptions {
                    https_only: self.config.endpoint.starts_with("https://"),
                    never_retry: true,
                    egress: Some(egress),
                    ..HardenedOptions::https()
                })
                .map_err(|_| transport())?,
            );
        }
        self.client.as_ref().ok_or_else(transport)
    }

    /// Whether the server lists `model`, asked without a generation: `GET {endpoint}/models`.
    /// `None` when the server answers but has no such list.
    pub(crate) fn lists(&mut self, model: &str) -> Result<Option<bool>, ModelError> {
        let authorization = self.authorization()?;
        let url = format!("{}/models", self.config.endpoint.trim_end_matches('/'));
        let timeout = self.config.request_timeout.min(LIST_TIMEOUT);
        let mut request = self.client()?.get(url).timeout(timeout);
        if let Some(authorization) = authorization {
            request = request.header(AUTHORIZATION, authorization);
        }
        let response = request.send().map_err(|error| send_error(&error))?;
        match response.status().as_u16() {
            200..=299 => {}
            401 | 403 => return Err(ModelError::new(ModelErrorKind::Auth)),
            404 | 405 => return Ok(None),
            _ => return Err(ModelError::new(ModelErrorKind::Unavailable)),
        }
        let mut bytes = Vec::new();
        response
            .take(MAX_RESPONSE_BYTES)
            .read_to_end(&mut bytes)
            .map_err(|_| ModelError::new(ModelErrorKind::Transport))?;
        let body: Value = serde_json::from_slice(&bytes).unwrap_or_default();
        let wanted = tagged(model);
        Ok(body["data"].as_array().map(|listed| {
            listed
                .iter()
                .filter_map(|entry| entry["id"].as_str())
                .any(|id| tagged(id) == wanted)
        }))
    }

    fn post(&mut self, body: &Value) -> Result<Value, ModelError> {
        let started = Instant::now();
        let authorization = self.authorization()?;
        let transport = || ModelError::new(ModelErrorKind::Transport);
        let invalid = || ModelError::new(ModelErrorKind::InvalidOutput);
        self.client()?;
        let timeout = self
            .config
            .request_timeout
            .checked_sub(started.elapsed())
            .filter(|remaining| !remaining.is_zero())
            .ok_or_else(transport)?;
        let url = format!(
            "{}/chat/completions",
            self.config.endpoint.trim_end_matches('/')
        );
        let mut request = self
            .client
            .as_ref()
            .ok_or_else(transport)?
            .post(url)
            .timeout(timeout)
            .header(CONTENT_TYPE, "application/json")
            .body(
                serde_json::to_vec(body)
                    .map_err(|_| ModelError::new(ModelErrorKind::InvalidRequest))?,
            );
        if let Some(authorization) = authorization {
            request = request.header(AUTHORIZATION, authorization);
        }
        let mut response = request.send().map_err(|error| send_error(&error))?;
        let retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|value| value.to_str().ok());
        let status = response.status().as_u16();
        if let Some(mut error) = http_error(status, retry_after, SystemTime::now()) {
            match status {
                // The address of the request is the same for every row.
                404 => error.kind = ModelErrorKind::ModelNotFound,
                400 => {
                    if let Some(kind) = refusal_of_every_row(&error_body(&mut response)) {
                        error.kind = kind;
                    }
                }
                _ => {}
            }
            return Err(error);
        }
        if response
            .headers()
            .get_all(CONTENT_ENCODING)
            .iter()
            .any(|value| value != "identity")
        {
            return Err(invalid());
        }
        let mut bytes = Vec::new();
        response
            .by_ref()
            .take(MAX_RESPONSE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| transport())?;
        if bytes.len() as u64 > MAX_RESPONSE_BYTES {
            return Err(invalid());
        }
        serde_json::from_slice(&bytes).map_err(|_| invalid())
    }

    /// The context `model` is loaded with, as Ollama lists its running models.
    fn loaded_context(&self, model: &str) -> Option<u64> {
        let base = self.config.endpoint.trim_end_matches('/');
        let url = format!("{}/api/ps", base.strip_suffix("/v1").unwrap_or(base));
        let response = self
            .client
            .as_ref()?
            .get(url)
            .timeout(self.config.request_timeout)
            .send()
            .ok()?;
        if !response.status().is_success() {
            return None;
        }
        let mut bytes = Vec::new();
        response
            .take(MAX_RESPONSE_BYTES)
            .read_to_end(&mut bytes)
            .ok()?;
        let body: Value = serde_json::from_slice(&bytes).ok()?;
        let wanted = tagged(model);
        body["models"].as_array()?.iter().find(|loaded| {
            loaded["name"]
                .as_str()
                .is_some_and(|name| tagged(name) == wanted)
        })?["context_length"]
            .as_u64()
    }

    /// Whether Ollama cut the prompt of `request` before it answered. The server is asked for the
    /// context only when the text is long for the tokens the answer counts, as a cut one is.
    fn cut(&self, request: &ModelRequest, response: &Value) -> bool {
        let Some(counted) = response["usage"]["prompt_tokens"].as_u64() else {
            return false;
        };
        let Ok(text) = user_text(request) else {
            return false;
        };
        let bytes = (text.len() + request.system_instruction.len()) as u64;
        counted > CUT_MARGIN
            && bytes >= (counted - CUT_MARGIN).saturating_mul(5)
            && self
                .loaded_context(&request.model)
                .is_some_and(|context| was_cut(counted, context, bytes))
    }
}

/// A request that got no answer: nothing to connect to, or a connection that did not finish.
fn send_error(error: &reqwest::Error) -> ModelError {
    ModelError::new(if error.is_connect() {
        ModelErrorKind::Unreachable
    } else {
        ModelErrorKind::Transport
    })
}

/// Whether the endpoint is plain HTTP beyond loopback that the block may use: the opt-in, no key,
/// and a host that is not an address outside the private ranges. The address is read as the client
/// reads it, so no other spelling of a public one passes.
fn private_http(config: &ChatConfig) -> bool {
    config.allow_private_http
        && config.api_key_secret.is_none()
        && !clyote_enrich::is_chat_base(&config.endpoint)
        && clyote_enrich::is_private_http_base(&config.endpoint)
        && reqwest::Url::parse(&config.endpoint)
            .is_ok_and(|url| EgressPolicy::private_only().check_url(&url).is_ok())
}

/// A model name with its tag, as Ollama lists it: a name without one is `:latest`.
fn tagged(name: &str) -> String {
    if name.rsplit('/').next().unwrap_or(name).contains(':') {
        name.to_owned()
    } else {
        format!("{name}:latest")
    }
}

/// Ollama cuts a prompt longer than the model's context and says nothing: it keeps the first few
/// tokens and the end, which leaves about half the context, and answers about that. Its count of
/// prompt tokens is the one sign: about half the context, for a text of at least two and a half
/// bytes for every token the context holds. Text that is mostly digits or codes has fewer bytes a
/// token and is not told apart.
fn was_cut(counted: u64, context: u64, bytes: u64) -> bool {
    let half = context / 2;
    (half..=half.saturating_add(CUT_MARGIN)).contains(&counted)
        && bytes.saturating_mul(2) >= context.saturating_mul(5)
}

/// What a `400` says about every request, when it is not about one input: the model, or a field
/// that each request holds with the same value. Read from the closed fields of the error object;
/// the one message looked at is Ollama's, which has no code for a model that does not chat.
/// Anything else is about the row, such as a text over the context length or a refused content.
fn refusal_of_every_row(body: &[u8]) -> Option<ModelErrorKind> {
    let body: Value = serde_json::from_slice(body).ok()?;
    let error = &body["error"];
    let code = error["code"].as_str().unwrap_or_default();
    let param = error["param"].as_str().unwrap_or_default();
    let message = error["message"].as_str().unwrap_or_default();
    if code == "model_not_found" {
        return Some(ModelErrorKind::ModelNotFound);
    }
    (matches!(param, "model" | "response_format" | "temperature" | "seed")
        || matches!(
            code,
            "unsupported_parameter" | "unsupported_value" | "invalid_json_schema"
        )
        || message.ends_with("does not support chat"))
    .then_some(ModelErrorKind::RequestRejected)
}

/// The text of the user message. An audio part cannot be sent.
fn user_text(request: &ModelRequest) -> Result<String, ModelError> {
    let invalid = || ModelError::new(ModelErrorKind::InvalidRequest);
    if request.parts.is_empty() || request.model.is_empty() {
        return Err(invalid());
    }
    let texts = request
        .parts
        .iter()
        .map(|part| match part {
            ModelPart::Text(text) => Ok(text.as_str()),
            ModelPart::Audio { .. } => Err(invalid()),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(texts.join("\n"))
}

pub(crate) fn request_body(request: &ModelRequest) -> Result<Value, ModelError> {
    if request.max_output_tokens == 0 {
        return Err(ModelError::new(ModelErrorKind::InvalidRequest));
    }
    Ok(json!({
        "model": request.model,
        "messages": [
            {"role": "system", "content": request.system_instruction},
            {"role": "user", "content": user_text(request)?},
        ],
        "response_format": {
            "type": "json_schema",
            "json_schema": {"name": "answer", "schema": json_schema(&request.response_schema)},
        },
        "temperature": 0,
        "seed": request.seed,
        "max_tokens": request.max_output_tokens,
    }))
}

fn charge(response: &Value, pricing: Pricing) -> Option<Charge> {
    let usage = Usage {
        input_tokens: response["usage"]["prompt_tokens"].as_u64()?,
        input_audio_tokens: 0,
        output_tokens: response["usage"]["completion_tokens"].as_u64()?,
        thoughts_tokens: 0,
    };
    Some(Charge {
        usage,
        cost_usd: usage.cost_usd(&pricing)?,
    })
}

fn answer(response: &Value, validator: &jsonschema::Validator) -> Result<Value, ModelError> {
    let invalid = || ModelError::new(ModelErrorKind::InvalidOutput);
    let choice = &response["choices"][0];
    if !choice["message"]["refusal"].is_null() {
        return Err(ModelError::new(ModelErrorKind::Blocked));
    }
    match choice["finish_reason"].as_str() {
        Some("stop") => {}
        Some("length") => return Err(ModelError::new(ModelErrorKind::OutputTruncated)),
        Some("content_filter") => return Err(ModelError::new(ModelErrorKind::Blocked)),
        _ => return Err(invalid()),
    }
    let text = choice["message"]["content"].as_str().ok_or_else(invalid)?;
    let output: Value = serde_json::from_str(text).map_err(|_| invalid())?;
    if !validator.is_valid(&output) {
        return Err(invalid());
    }
    Ok(output)
}

/// The input tokens of `request`, estimated from its bytes.
fn estimated_input(request: &ModelRequest) -> Result<u64, ModelError> {
    let bytes = user_text(request)?.len()
        + request.system_instruction.len()
        + request.response_schema.to_string().len();
    Ok((bytes as u64).div_ceil(ESTIMATE_BYTES_PER_TOKEN))
}

/// What an answer without `usage` is charged: the estimated input and the whole output the request
/// allows.
fn assumed_charge(request: &ModelRequest, pricing: Pricing) -> Result<Charge, ModelError> {
    let usage = Usage {
        input_tokens: estimated_input(request)?,
        input_audio_tokens: 0,
        output_tokens: u64::from(request.max_output_tokens),
        thoughts_tokens: 0,
    };
    let cost_usd = usage
        .cost_usd(&pricing)
        .ok_or_else(|| ModelError::new(ModelErrorKind::InvalidRequest))?;
    Ok(Charge { usage, cost_usd })
}

/// The answer and its cost. A billed answer that cannot be used keeps its charge.
pub(crate) fn parse_response(
    response: &Value,
    validator: &jsonschema::Validator,
    pricing: Pricing,
    model: &str,
    assumed: Charge,
) -> Result<ModelResponse, ModelError> {
    let charge = charge(response, pricing).unwrap_or(assumed);
    let output = answer(response, validator).map_err(|mut error| {
        error.charge = Some(charge);
        error
    })?;
    Ok(ModelResponse {
        output,
        model_version: response["model"]
            .as_str()
            .filter(|version| !version.is_empty())
            .unwrap_or(model)
            .to_owned(),
        usage: charge.usage,
        cost_usd: charge.cost_usd,
    })
}

impl Model for ChatModel {
    fn generate(&mut self, request: &ModelRequest) -> Result<ModelResponse, ModelError> {
        let validator = response_validator(&request.response_schema)?;
        let body = request_body(request)?;
        let pricing = self.config.pricing;
        let assumed = assumed_charge(request, pricing)?;
        let response = self.post(&body).map_err(|mut error| {
            // A successful status with a body that cannot be read was still generated.
            if error.kind == ModelErrorKind::InvalidOutput {
                error.charge = Some(assumed);
            }
            error
        })?;
        if self.config.ollama && self.cut(request, &response) {
            let mut error = ModelError::new(ModelErrorKind::ContextExceeded);
            error.charge = Some(charge(&response, pricing).unwrap_or(assumed));
            return Err(error);
        }
        parse_response(&response, &validator, pricing, &request.model, assumed)
    }

    fn count_tokens(&mut self, request: &ModelRequest) -> Result<TokenCount, ModelError> {
        Ok(TokenCount {
            total_tokens: estimated_input(request)?,
            audio_tokens: 0,
        })
    }
}

#[cfg(test)]
#[path = "../tests/unit/chat/tests.rs"]
mod tests;
