//! The one MiniJinja environment of `clyote enrich`, with limits: a prompt or a `metadata`
//! template that loops or builds text without end fails, and neither hangs the run nor takes the
//! memory of the machine. The fuel limits the work, [`bounded`] what is held in memory, and
//! [`Bounded`] the text written out.

mod bounded;

use std::collections::HashSet;
use std::io::{self, Write};

use minijinja::{Environment, ErrorKind, Template, UndefinedBehavior, Value};

/// The longest template, in bytes: the longest `prompt:` file a stage reads.
pub(crate) const MAX_SOURCE_BYTES: usize = 256 * 1024;
/// The fuel of one render, about one unit for each step the engine takes. A loop over the segments
/// of a long transcript takes some thousands.
const FUEL: u64 = 10_000_000;
/// The longest text of one render, in bytes. It is the size of the largest committed object a row
/// can come from (`clyote_core::commit::MAX_OBJECT_BYTES`; this library depends on no crate of the
/// workspace), so a prompt that holds a large document once is never refused.
pub(crate) const MAX_OUTPUT_BYTES: usize = 64 * 1024 * 1024;

/// The code of a template that passes one of the limits.
pub(crate) const CODE_PROMPT_LIMIT: &str = "ENR-PROMPT-LIMIT";

/// Why a template gave nothing. It never carries a value of a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    /// The template passes a limit of its size, its work or its text.
    Limit,
    /// The template does not parse, or its render failed for another reason.
    Template(ErrorKind),
}

impl From<minijinja::Error> for Failure {
    fn from(error: minijinja::Error) -> Self {
        match error.kind() {
            // [`Bounded`] and the measures of [`bounded`] refuse with `WriteFailure`.
            ErrorKind::OutOfFuel | ErrorKind::WriteFailure => Self::Limit,
            _ if limit_below(&error) => Self::Limit,
            kind => Self::Template(kind),
        }
    }
}

/// Whether a limit is what `error` comes from: a filter that applies another may wrap it.
fn limit_below(error: &minijinja::Error) -> bool {
    let mut next = std::error::Error::source(error);
    while let Some(cause) = next {
        if cause
            .downcast_ref::<minijinja::Error>()
            .is_some_and(|e| matches!(e.kind(), ErrorKind::OutOfFuel | ErrorKind::WriteFailure))
        {
            return true;
        }
        next = cause.source();
    }
    false
}

/// The environment every template of `clyote enrich` is read and rendered in: a name that the
/// context does not have is an error, a render has a limit of fuel, and what it builds is measured.
fn environment<'a>() -> Environment<'a> {
    let mut environment = Environment::new();
    environment.set_undefined_behavior(UndefinedBehavior::Strict);
    environment.set_fuel(Some(FUEL));
    bounded::install(&mut environment);
    environment
}

/// `source` as it is compiled: see [`bounded::rewrite`].
fn prepare(source: &str) -> Result<String, Failure> {
    if source.len() > MAX_SOURCE_BYTES {
        return Err(Failure::Limit);
    }
    bounded::rewrite(source)
}

fn compile<'a>(
    environment: &'a Environment<'a>,
    prepared: &'a str,
) -> Result<Template<'a, 'a>, Failure> {
    Ok(environment.template_from_str(prepared)?)
}

/// Whether `source` is a template that parses.
pub(crate) fn check(source: &str) -> Result<(), Failure> {
    let prepared = prepare(source)?;
    let environment = environment();
    compile(&environment, &prepared).map(|_| ())
}

/// The names `source` may look up, each with the attributes written after it. A template that does
/// not parse renders nothing, so it names nothing.
pub(crate) fn variables(source: &str) -> HashSet<String> {
    let Ok(prepared) = prepare(source) else {
        return HashSet::new();
    };
    let environment = environment();
    let mut names = compile(&environment, &prepared)
        .map(|template| template.undeclared_variables(true))
        .unwrap_or_default();
    names.retain(|name| !bounded::is_internal(name));
    names
}

/// `source` rendered with `context`.
pub(crate) fn render(source: &str, context: Value) -> Result<String, Failure> {
    let prepared = prepare(source)?;
    let environment = environment();
    let template = compile(&environment, &prepared)?;
    let mut out = Bounded(Vec::new());
    template.render_captured_to(context, &mut out)?;
    String::from_utf8(out.0).map_err(|_| Failure::Template(ErrorKind::InvalidOperation))
}

/// The text of a render, which stops at [`MAX_OUTPUT_BYTES`].
struct Bounded(Vec<u8>);

impl Write for Bounded {
    fn write(&mut self, part: &[u8]) -> io::Result<usize> {
        if part.len() > MAX_OUTPUT_BYTES - self.0.len() {
            return Err(io::Error::other("the text of the template is too long"));
        }
        self.0.extend_from_slice(part);
        Ok(part.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "../tests/unit/template/tests.rs"]
mod tests;
