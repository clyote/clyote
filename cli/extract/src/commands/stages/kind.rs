//! What each kind of stage does for each verb. A verb asks the kind of the stage it was given and
//! names no kind of its own, so a new kind of stage is one entry here and changes no verb.
//!
//! A kind is run by its surface, as a child: each verb is one of the surface's commands.

use clyote_core::transform::Tool;
use clyote_runtime::companion;
use serde_json::Value;

/// One kind of stage.
pub(crate) struct Kind {
    /// The surface that runs a stage of this kind.
    pub(crate) surface: &'static companion::Tool,
    /// The variable that sets the log level of that surface.
    pub(crate) log_level: &'static str,
    /// Whether a run of it calls a model, which costs money: `run` then needs `--with-enrich`.
    pub(crate) costs_money: bool,
    /// The surface's command for `run`.
    pub(crate) run: &'static str,
    /// The surface's command that counts what a run would call, or `None` when it calls nothing.
    pub(crate) plan: Option<&'static str>,
    /// The surface's command for `sample`, or `None` when the kind has none.
    pub(crate) sample: Option<&'static str>,
    /// The surface's command for `show`.
    pub(crate) show: &'static str,
    /// The surface's command for what it holds beside its last run, or `None`.
    pub(crate) status: Option<&'static str>,
    /// The most a period of its runs may cost, from the stage's own keys.
    pub(crate) ceiling: fn(&Value) -> Option<Ceiling>,
}

// `validate` is every surface's `validate`, which the companion lookup runs.

const TRANSFORM: Kind = Kind {
    surface: &companion::TRANSFORM,
    log_level: clyote_core::product::env::TRANSFORM_LOG_LEVEL,
    costs_money: false,
    run: "run",
    plan: None,
    sample: Some("sample"),
    show: "describe",
    status: None,
    ceiling: |_| None,
};

const ENRICH: Kind = Kind {
    surface: &companion::ENRICH,
    log_level: clyote_core::product::env::ENRICH_LOG_LEVEL,
    costs_money: true,
    run: "run",
    plan: Some("plan"),
    sample: None,
    show: "describe",
    status: Some("status"),
    ceiling: |block| Some(token_ceiling(block)),
};

/// The kind of the stages of `tool`.
pub(crate) fn of(tool: Tool) -> &'static Kind {
    match tool {
        Tool::Transform => &TRANSFORM,
        Tool::Enrich => &ENRICH,
    }
}

/// The token limit of a stage that calls a model, and what it can cost at the stage's prices.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Ceiling {
    pub(crate) max_tokens: Option<u64>,
    /// `day` or `month`; `None` when the limit is for one run or is not set.
    pub(crate) period: Option<String>,
    /// USD: every token of the limit at the highest of the model's prices. `None` without a
    /// limit or without prices.
    pub(crate) max_usd: Option<f64>,
    /// Whether the tokens of a request are estimated before it is sent, not counted: a
    /// `chat_completions` endpoint has no count, so a run may pass the limit by the error.
    pub(crate) approximate: bool,
    /// An `ollama` model on this machine with no price: the line says so.
    pub(crate) local: bool,
}

impl Ceiling {
    /// The ceiling as a person reads it.
    pub(crate) fn line(&self) -> String {
        let Some(tokens) = self.max_tokens else {
            return "No token limit: set budget.max_tokens to bound what it can cost.".to_owned();
        };
        let each = self
            .period
            .as_ref()
            .map_or(String::new(), |period| format!(" each {period}"));
        let (most, no_more) = if self.approximate {
            ("About", "about")
        } else {
            ("At most", "no more than")
        };
        let mut line = match self.max_usd {
            Some(_) if self.local => {
                format!("{most} {tokens} tokens{each} (budget.max_tokens): local, no cost.")
            }
            Some(usd) => format!(
                "{most} {tokens} tokens{each} (budget.max_tokens): {no_more} ${usd:.2} at the model's prices."
            ),
            None => format!(
                "{most} {tokens} tokens{each} (budget.max_tokens). Set model.pricing to see it in USD."
            ),
        };
        if self.approximate {
            line.push_str(
                " This provider's tokens are estimated before a call, so a run may pass the limit a little before it stops.",
            );
        }
        line
    }

    pub(crate) fn json(&self) -> Value {
        serde_json::json!({
            "max_tokens": self.max_tokens,
            "period": self.period,
            "max_usd": self.max_usd,
            "approximate": self.approximate,
        })
    }
}

/// Reads `budget` and `model.pricing` (USD per million tokens) of a stage.
fn token_ceiling(block: &Value) -> Ceiling {
    let max_tokens = block.pointer("/budget/max_tokens").and_then(Value::as_u64);
    let provider = block.pointer("/model/provider").and_then(Value::as_str);
    // A server of one's own with no `pricing` costs nothing.
    let free_ollama = provider == Some("ollama") && block.pointer("/model/pricing").is_none();
    let highest = block
        .pointer("/model/pricing")
        .and_then(Value::as_object)
        .and_then(|prices| {
            prices
                .values()
                .filter_map(Value::as_f64)
                .max_by(f64::total_cmp)
        })
        .or(free_ollama.then_some(0.0));
    Ceiling {
        max_tokens,
        period: max_tokens
            .and(block.pointer("/budget/period").and_then(Value::as_str))
            .map(str::to_owned),
        max_usd: max_tokens
            .zip(highest)
            .map(|(tokens, price)| tokens as f64 * price / 1_000_000.0),
        approximate: matches!(provider, Some("chat_completions" | "ollama")),
        local: free_ollama && is_local_ollama(block),
    }
}

/// Whether an `ollama` block's rows stay on this machine: its address is loopback (the default is)
/// and its model is not one the server passes to Ollama's cloud. The same rule as the stage's own
/// plan, read from the document because this command does not link the engine.
fn is_local_ollama(block: &Value) -> bool {
    let text = |pointer| block.pointer(pointer).and_then(Value::as_str);
    let name = text("/model/name").unwrap_or_default();
    let here = text("/model/endpoint").is_none_or(|endpoint| {
        let rest = endpoint
            .split_once("://")
            .map_or(endpoint, |(_, rest)| rest);
        let authority = rest.split('/').next().unwrap_or_default();
        let host = match authority.rsplit_once(':') {
            Some((host, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => host,
            _ => authority,
        };
        matches!(host, "localhost" | "127.0.0.1" | "[::1]")
    });
    here && !name.ends_with(":cloud") && !name.ends_with("-cloud")
}
