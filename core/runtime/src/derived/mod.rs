//! The derived-output runner shared by the tools that write tables derived from a pipeline's
//! committed rows: `clyote-transform` (SQL over the rows) and `clyote enrich` (enrichment of the rows).
//!
//! The runner owns what is the same for every such tool: the input run that captures the origin
//! view ([`sink`]), the output pipeline `<pipeline>--<table>` of each table ([`output`]), the
//! source family that feeds its nested run ([`family`]), the spool files that keep the input and the
//! outputs off the heap between the steps ([`spool`]), the one control store shared by
//! the input run and the nested runs ([`shared`]), the checks that run before anything commits
//! ([`guard`]), the commit protocol with its lease, keys and replay ([`run`]) and the post-commit
//! Iceberg and event publication of each output run ([`publication`]). What differs is one closure
//! from the captured input relations to the rows of an output: an [`run::OutputProducer`]. The
//! runner names no SQL engine and no model provider.

use clyote_core::Diagnostic;
use serde_json::{Value, json};

pub mod convert;
pub mod family;
pub mod guard;
pub mod output;
pub mod overlay;
#[cfg(any(feature = "gcs", feature = "localfs"))]
pub mod publication;
pub mod run;
mod run_key;
pub mod shared;
pub mod sink;
pub mod spool;
pub mod table;
pub mod target;

/// The block of the pipeline document that a derived stage runs for: `clyote-transform` or `clyote enrich`. A
/// refusal of the stage points at the block's own keys, so each tool's diagnostics name its own
/// block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Block(&'static str);

impl Block {
    /// The `transform` block.
    pub const TRANSFORM: Self = Self("transform");
    /// The `enrich` block.
    pub const ENRICH: Self = Self("enrich");

    /// The run outcome code of a stage whose input streams cannot be named.
    #[must_use]
    pub fn input_invalid_code(self) -> &'static str {
        if self == Self::ENRICH {
            "enrich_input_invalid"
        } else {
            "transform_input_invalid"
        }
    }

    /// How a line of the stage on standard error names one of its outputs.
    #[must_use]
    pub fn output_label(self, table: &str) -> String {
        format!("{} output {table}", self.0)
    }

    /// The JSON pointer of the block.
    #[must_use]
    pub fn path(self) -> String {
        format!("/{}", self.0)
    }

    /// The JSON pointer of the block's `outputs` map.
    #[must_use]
    pub fn outputs_path(self) -> String {
        format!("/{}/outputs", self.0)
    }

    /// The JSON pointer of one output table.
    #[must_use]
    pub fn output_path(self, table: &str) -> String {
        format!("/{}/outputs/{table}", self.0)
    }

    /// The JSON pointer of one input stream of the stage.
    #[must_use]
    pub fn stream_path(self, name: &str) -> String {
        format!("/{}/streams/{name}", self.0)
    }
}

/// A refusal of the pipeline document with a registered code, at a JSON pointer.
pub fn diagnostic(code: &'static str, path: String, message: &'static str) -> Diagnostic {
    Diagnostic {
        code,
        document: "pipeline",
        path: clyote_core::transform::retarget(&path),
        message,
        http_error: None,
    }
}

/// Why the run of this thread was refused by its stage, for the result the run prints: the stored
/// outcome holds one closed word (`execution_failed`, `budget_exceeded`), which cannot say that a
/// repeat fails the same way.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// The registered code of the refusal.
    pub code: String,
    /// The limit the run passed, as the document, the environment or the stage names it.
    pub limit: Option<&'static str>,
}

impl Refusal {
    /// Puts the refusal in the JSON of a failed run: its code, whether a repeat can end
    /// differently, and the limit. The stored `error_code` stays.
    pub fn mark(&self, value: &mut Value) {
        let class = clyote_core::execution::retry_class(None, Some(&self.code));
        value["code"] = json!(self.code);
        value["retry_class"] = json!(class);
        value["retryable"] = json!(clyote_core::execution::is_retryable(class));
        if let Some(limit) = self.limit {
            value["limit"] = json!(limit);
        }
    }
}

thread_local! {
    static REFUSAL: std::cell::RefCell<Option<Refusal>> = const { std::cell::RefCell::new(None) };
}

/// Notes a refusal of the run on this thread. The first one stays: what follows is its effect.
pub fn note_refusal(code: &str, limit: Option<&'static str>) {
    REFUSAL.with(|noted| {
        noted.borrow_mut().get_or_insert_with(|| Refusal {
            code: code.to_owned(),
            limit,
        });
    });
}

/// The refusal this thread noted since the last take, taken. A tool takes it before a run starts
/// and again when the run ends.
pub fn take_refusal() -> Option<Refusal> {
    REFUSAL.with(|noted| noted.borrow_mut().take())
}
