//! What a render may hold in memory. The fuel counts steps, not bytes: thirty steps of `~` that
//! double a text build a gigabyte. So every value a template can make larger is measured.
//!
//! - A value that `~`, `+`, `*` or a filter takes or gives: [`MAX_VALUE_BYTES`].
//! - Everything one render builds, the values thrown away included: [`MAX_BUILT_BYTES`]. What a
//!   render holds is never more than what it built.
//!
//! MiniJinja has no hook for this, so [`rewrite`] writes the template again before it is
//! compiled: the three operators become calls, and a text that is kept inside the template (a
//! `set` or `filter` block, a slice) goes through a call that counts it. Nothing else changes: the
//! calls give the value MiniJinja's own operator or filter gives. The rewrite also keeps the
//! compiler from working out `"a" * 100000000` while it reads the template.

use std::borrow::Cow;

use minijinja::machinery::ast::{BinOp, BinOpKind, CallArg, Expr, ForLoop, Spanned, Stmt};
use minijinja::machinery::{Span, Token};
use minijinja::value::{Rest, ValueKind, ValueOrKwargs};
use minijinja::{Environment, Error, ErrorKind, State, UndefinedBehavior, Value};

use super::{Failure, MAX_OUTPUT_BYTES};

/// The largest value, in bytes: a text that holds the largest document twice.
const MAX_VALUE_BYTES: u64 = 2 * MAX_OUTPUT_BYTES as u64;
/// The bytes one render may build in all.
const MAX_BUILT_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// What one item of a list or one key of a map counts for.
const ITEM_BYTES: u64 = 16;
/// The deepest value that is measured.
const MAX_DEPTH: u64 = 500;
/// The most terms of one chain, as in `a ~ b ~ c`.
const MAX_TERMS: usize = 1000;
/// The widest indentation of `tojson`.
const MAX_INDENT: u64 = 64;
/// The prefix of the names [`rewrite`] writes. A template may not use it.
const PREFIX: &str = "__bounded_";
/// Where one render keeps the count of what it built.
const BUILT: &str = "__bounded_built";

fn too_much() -> Error {
    // `Failure::Limit` is what this kind reads as.
    Error::new(ErrorKind::WriteFailure, "the template builds too much")
}

/// Whether a name is one that [`rewrite`] writes.
pub(super) fn is_internal(name: &str) -> bool {
    name.starts_with(PREFIX)
}

/// The size of `value` with all it holds, added to `total`. `indent` is what a printed form puts
/// before an item for each level.
fn measure(value: &Value, indent: u64, depth: u64, total: &mut u64, cap: u64) -> Result<(), Error> {
    if depth > MAX_DEPTH {
        return Err(too_much());
    }
    let pad = depth.saturating_mul(indent);
    match value.kind() {
        ValueKind::String | ValueKind::Bytes => {
            *total = total.saturating_add(value.as_bytes().map_or(0, <[u8]>::len) as u64);
        }
        ValueKind::Seq | ValueKind::Iterable => {
            for item in value.try_iter()? {
                *total = total.saturating_add(ITEM_BYTES + pad);
                measure(&item, indent, depth + 1, total, cap)?;
            }
        }
        ValueKind::Map => {
            for key in value.try_iter()? {
                *total = total.saturating_add(2 * ITEM_BYTES + pad);
                measure(&key, indent, depth + 1, total, cap)?;
                if let Ok(held) = value.get_item(&key) {
                    measure(&held, indent, depth + 1, total, cap)?;
                }
            }
        }
        _ => {}
    }
    if *total > cap {
        return Err(too_much());
    }
    Ok(())
}

/// The size of `value` with all it holds, at most `cap`.
fn deep(value: &Value, indent: u64, cap: u64) -> Result<u64, Error> {
    let mut total = 0;
    measure(value, indent, 0, &mut total, cap)?;
    Ok(total)
}

/// The number of items of a list or a map.
fn items(value: &Value) -> Result<u64, Error> {
    if let Some(len) = value.len() {
        return Ok(len as u64);
    }
    let most = MAX_BUILT_BYTES / ITEM_BYTES;
    let count = value.try_iter()?.take(most as usize + 1).count() as u64;
    if count > most {
        return Err(too_much());
    }
    Ok(count)
}

/// The size of what a new value of its own holds: the bytes of a text, the places of a list. The
/// items of a list are shared with where they come from, and were counted when they were built.
fn flat(value: &Value) -> Result<u64, Error> {
    Ok(match value.kind() {
        ValueKind::String | ValueKind::Bytes => value.as_bytes().map_or(0, <[u8]>::len) as u64,
        ValueKind::Seq | ValueKind::Iterable | ValueKind::Map => {
            items(value)?.saturating_mul(ITEM_BYTES)
        }
        _ => 0,
    })
}

/// [`flat`], with the places of the lists one level down, which `batch`, `slice` and `zip` make.
fn shallow(value: &Value) -> Result<u64, Error> {
    let mut total = flat(value)?;
    if matches!(value.kind(), ValueKind::Seq | ValueKind::Iterable) {
        for item in value.try_iter()? {
            if matches!(item.kind(), ValueKind::Seq | ValueKind::Iterable) {
                total = total.saturating_add(flat(&item)?);
                if total > MAX_BUILT_BYTES {
                    return Err(too_much());
                }
            }
        }
    }
    Ok(total)
}

/// Counts `bytes` against what this render may build.
fn charge(state: &mut State, bytes: u64) -> Result<(), Error> {
    let built = state
        .get_temp(BUILT)
        .and_then(|value| u64::try_from(value).ok())
        .unwrap_or(0)
        .saturating_add(bytes);
    if built > MAX_BUILT_BYTES {
        return Err(too_much());
    }
    state.set_temp(BUILT, Value::from(built));
    Ok(())
}

#[derive(Clone, Copy)]
enum Operator {
    Add,
    Concat,
    Mul,
}

impl Operator {
    const fn function(self) -> &'static str {
        match self {
            Self::Add => "__bounded_add",
            Self::Concat => "__bounded_cat",
            Self::Mul => "__bounded_mul",
        }
    }

    const fn source(self) -> &'static str {
        match self {
            Self::Add => "a + b",
            Self::Concat => "a ~ b",
            Self::Mul => "a * b",
        }
    }

    /// The size the result will have, known before it is built.
    fn size(self, left: &Value, right: &Value) -> Result<u64, Error> {
        Ok(match self {
            Self::Add => flat(left)?.saturating_add(flat(right)?),
            // Both sides become text.
            Self::Concat => {
                deep(left, 0, MAX_VALUE_BYTES)?.saturating_add(deep(right, 0, MAX_VALUE_BYTES)?)
            }
            Self::Mul => {
                let (held, times) = match usize::try_from(right.clone()) {
                    Ok(times) => (left, times),
                    Err(_) => match usize::try_from(left.clone()) {
                        Ok(times) => (right, times),
                        Err(_) => return Ok(0),
                    },
                };
                flat(held)?.saturating_mul(times as u64)
            }
        })
    }
}

/// `args` joined by MiniJinja's own operator, from the left.
fn operate(
    pristine: &Environment<'static>,
    operator: Operator,
    state: &mut State,
    args: &[Value],
) -> Result<Value, Error> {
    let mut args = args.iter();
    let mut left = args.next().cloned().ok_or_else(too_much)?;
    let apply = pristine.compile_expression(operator.source())?;
    for right in args {
        if operator.size(&left, right)? > MAX_VALUE_BYTES {
            return Err(too_much());
        }
        left = apply.eval(minijinja::context! { a => left, b => right.clone() })?;
        charge(state, flat(&left)?)?;
    }
    Ok(left)
}

/// How a filter's result is counted.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// It writes new text.
    Builds,
    /// It puts what it was given in another order or shape.
    Arranges,
}

/// The argument `name`, when it was given by its name.
fn keyword(args: &[Value], name: &str) -> Option<Value> {
    args.last()
        .filter(|value| value.is_kwargs())
        .and_then(|value| value.get_attr(name).ok())
        .filter(|value| !value.is_undefined())
}

/// The argument at `index`, or else the one called `name`.
fn argument(args: &[Value], index: usize, name: &str) -> Option<Value> {
    args.get(index)
        .filter(|value| !value.is_kwargs())
        .cloned()
        .or_else(|| keyword(args, name))
}

fn number(value: Option<Value>) -> Option<u64> {
    value.and_then(|value| u64::try_from(value).ok())
}

fn text(value: &Value) -> Cow<'_, str> {
    value
        .as_str()
        .map_or_else(|| Cow::Owned(value.to_string()), Cow::Borrowed)
}

/// The widths and precisions a `printf` format asks for, added up, and how many fields it has.
fn printf_widths(format: &str, largest_argument: u64) -> (u64, u64) {
    let mut chars = format.chars().peekable();
    let (mut fields, mut widths) = (0_u64, 0_u64);
    while let Some(c) = chars.next() {
        if c != '%' {
            continue;
        }
        if chars.next_if_eq(&'%').is_some() {
            continue;
        }
        fields += 1;
        if chars.next_if_eq(&'(').is_some() {
            chars.by_ref().find(|&c| c == ')');
        }
        while chars.next_if(|c| "-+ #0".contains(*c)).is_some() {}
        loop {
            let mut width = 0_u64;
            if chars.next_if_eq(&'*').is_some() {
                width = largest_argument;
            }
            while let Some(digit) = chars.next_if(char::is_ascii_digit) {
                width = width
                    .saturating_mul(10)
                    .saturating_add(u64::from(digit) - u64::from('0'));
            }
            widths = widths.saturating_add(width);
            if chars.next_if_eq(&'.').is_none() {
                break;
            }
        }
    }
    (fields, widths)
}

/// Refuses the calls whose result is much larger than what they take, before they build it.
fn refuse_growth(name: &str, args: &[Value]) -> Result<(), Error> {
    let Some(value) = args.first() else {
        return Ok(());
    };
    let size = match name {
        "replace" => {
            let (Some(from), Some(to)) = (args.get(1), args.get(2)) else {
                return Ok(());
            };
            let (held, from, to) = (text(value), text(from), text(to));
            let matches = if from.is_empty() {
                held.chars().count() + 1
            } else {
                held.matches(from.as_ref()).count()
            };
            (held.len() as u64).saturating_add((matches as u64).saturating_mul(to.len() as u64))
        }
        "join" => {
            let between = argument(args, 1, "d").map_or(0, |d| text(&d).len() as u64);
            let count = value.len().unwrap_or(0) as u64;
            deep(value, 0, MAX_VALUE_BYTES)?.saturating_add(count.saturating_mul(between))
        }
        "indent" => {
            let width = number(argument(args, 1, "width")).unwrap_or(4);
            let held = text(value);
            let lines = held.matches('\n').count() as u64 + 1;
            (held.len() as u64).saturating_add(lines.saturating_mul(width))
        }
        "format" => {
            let Some(format) = value.as_str() else {
                return Ok(());
            };
            let mut all = 0_u64;
            let mut largest = 0_u64;
            let mut largest_number = 0_u64;
            for arg in &args[1..] {
                let size = deep(arg, 0, MAX_VALUE_BYTES)?;
                all = all.saturating_add(size);
                largest = largest.max(size);
                largest_number = largest_number.max(number(Some(arg.clone())).unwrap_or(0));
            }
            let (fields, widths) = printf_widths(format, largest_number);
            // A field that names its value may name the same one again.
            let taken = if format.contains("%(") {
                fields.saturating_mul(largest)
            } else {
                all
            };
            (format.len() as u64)
                .saturating_add(taken)
                .saturating_add(widths)
        }
        // `batch(n, fill)` and `slice(n, fill)` make `n` places however short the list is.
        "batch" | "slice" => number(args.get(1).cloned())
            .unwrap_or(0)
            .saturating_mul(ITEM_BYTES),
        _ => return Ok(()),
    };
    if size > MAX_VALUE_BYTES {
        return Err(too_much());
    }
    Ok(())
}

/// The indentation a call prints its value with.
fn indentation(name: &str, args: &[Value]) -> Result<u64, Error> {
    Ok(match name {
        "pprint" | "debug" => 4,
        "tojson" => match argument(args, 1, "indent") {
            None => 0,
            Some(value) => match number(Some(value.clone())) {
                Some(width) if width <= MAX_INDENT => width,
                Some(_) => return Err(too_much()),
                None => u64::from(value.is_true()) * 2,
            },
        },
        _ => 0,
    })
}

/// MiniJinja's own filter or function, with what it takes and gives measured.
fn guarded(
    name: &'static str,
    kind: Kind,
    raw: Value,
) -> impl Fn(&mut State, Rest<ValueOrKwargs>) -> Result<Value, Error> + Send + Sync + 'static {
    move |state: &mut State, args: Rest<ValueOrKwargs>| {
        let args: Vec<Value> = args.0.into_iter().map(Value::from).collect();
        match kind {
            Kind::Builds => {
                let indent = indentation(name, &args)?;
                let mut total = 0;
                for arg in &args {
                    measure(arg, indent, 0, &mut total, MAX_VALUE_BYTES)?;
                }
                // `debug()` with no argument prints every name it knows.
                if name == "debug" && args.is_empty() {
                    let names: Vec<String> = state
                        .known_variables()
                        .into_iter()
                        .map(Cow::into_owned)
                        .collect();
                    for held in names.iter().filter_map(|name| state.lookup(name)) {
                        measure(&held, indent, 0, &mut total, MAX_VALUE_BYTES)?;
                    }
                }
            }
            Kind::Arranges => {
                for arg in &args {
                    if flat(arg)? > MAX_VALUE_BYTES {
                        return Err(too_much());
                    }
                }
            }
        }
        refuse_growth(name, &args)?;
        let result = raw.call(state, &args)?;
        let size = match kind {
            Kind::Builds => deep(&result, 0, MAX_BUILT_BYTES)?,
            Kind::Arranges => shallow(&result)?,
        };
        charge(state, size)?;
        Ok(result)
    }
}

/// Adds the calls [`rewrite`] writes and puts the measures on MiniJinja's own filters. A filter
/// that gives one item, a number or a truth is left as it is.
pub(super) fn install(environment: &mut Environment<'_>) {
    let mut pristine = Environment::new();
    pristine.set_undefined_behavior(UndefinedBehavior::Strict);
    let pristine = std::sync::Arc::new(pristine);
    for operator in [Operator::Add, Operator::Concat, Operator::Mul] {
        let pristine = std::sync::Arc::clone(&pristine);
        environment.add_function(
            operator.function(),
            move |state: &mut State, args: Rest<Value>| {
                operate(&pristine, operator, state, &args.0)
            },
        );
    }
    environment.add_function("__bounded_emit", |state: &mut State, value: Value| {
        charge(state, deep(&value, 0, MAX_BUILT_BYTES)?)?;
        Ok::<_, Error>(value)
    });
    environment.add_function("__bounded_slice", |state: &mut State, value: Value| {
        charge(state, shallow(&value)?)?;
        Ok::<_, Error>(value)
    });
    environment.add_function(
        "__bounded_turns",
        |state: &mut State, value: Value, bytes: u64| {
            let turns = match value.kind() {
                ValueKind::Undefined | ValueKind::None => 0,
                ValueKind::String => value.len().unwrap_or(0) as u64,
                _ => items(&value).unwrap_or(0),
            };
            charge(state, turns.saturating_mul(bytes))?;
            Ok::<_, Error>(value)
        },
    );

    macro_rules! guard {
        ($kind:ident, $add:ident, $($name:literal => $builtin:path),+ $(,)?) => {$(
            environment.$add(
                $name,
                guarded($name, Kind::$kind, Value::from_function($builtin)),
            );
        )+};
    }
    use minijinja::{filters, functions};
    guard!(Builds, add_filter,
        "safe" => filters::safe,
        "escape" => filters::escape,
        "e" => filters::escape,
        "lower" => filters::lower,
        "upper" => filters::upper,
        "title" => filters::title,
        "capitalize" => filters::capitalize,
        "replace" => filters::replace,
        "trim" => filters::trim,
        "join" => filters::join,
        "split" => filters::split,
        "lines" => filters::lines,
        "string" => filters::string,
        "sum" => filters::sum,
        "indent" => filters::indent,
        "pprint" => filters::pprint,
        "format" => filters::format,
        "tojson" => filters::tojson,
        "urlencode" => filters::urlencode,
    );
    guard!(Arranges, add_filter,
        "dictsort" => filters::dictsort,
        "items" => filters::items,
        "reverse" => filters::reverse,
        "sort" => filters::sort,
        "list" => filters::list,
        "batch" => filters::batch,
        "slice" => filters::slice,
        "select" => filters::select,
        "reject" => filters::reject,
        "selectattr" => filters::selectattr,
        "rejectattr" => filters::rejectattr,
        "map" => filters::map,
        "groupby" => filters::groupby,
        "unique" => filters::unique,
        "chain" => filters::chain,
        "zip" => filters::zip,
    );
    guard!(Builds, add_function, "debug" => functions::debug);
    guard!(Arranges, add_function, "dict" => functions::dict);
}

/// One change to the source: `cut` bytes at `at` give way to `text`.
struct Edit {
    at: usize,
    cut: usize,
    text: Cow<'static, str>,
}

/// Where a statement is.
#[derive(Clone, Copy, Default)]
struct Place {
    /// Its text is kept by the template and not written out.
    captured: bool,
    /// Its values are made into text whole before they are written.
    escaped: bool,
    /// The bytes of plain text one turn of the nearest `recursive` loop keeps.
    recursion: u64,
}

struct Rewriter<'s> {
    tokens: Vec<(Token<'s>, Span)>,
    edits: Vec<Edit>,
}

/// The bytes of plain text one turn of a loop with this body keeps. An inner loop counts its own.
fn text_per_turn(body: &[Stmt<'_>], captured: bool) -> u64 {
    body.iter()
        .map(|statement| match statement {
            Stmt::Template(t) => text_per_turn(&t.children, captured),
            Stmt::EmitRaw(raw) if captured => raw.raw.len() as u64,
            Stmt::IfCond(c) => {
                text_per_turn(&c.true_body, captured) + text_per_turn(&c.false_body, captured)
            }
            Stmt::WithBlock(w) => text_per_turn(&w.body, captured),
            Stmt::SetBlock(s) => text_per_turn(&s.body, true),
            Stmt::FilterBlock(f) => text_per_turn(&f.body, true),
            Stmt::AutoEscape(a) => text_per_turn(&a.body, captured),
            Stmt::ForLoop(f) => text_per_turn(&f.else_body, captured),
            Stmt::EmitRaw(_) | Stmt::EmitExpr(_) | Stmt::Set(_) | Stmt::Do(_) => 0,
        })
        .sum()
}

impl<'s> Rewriter<'s> {
    fn insert(&mut self, at: usize, text: impl Into<Cow<'static, str>>) {
        self.edits.push(Edit {
            at,
            cut: 0,
            text: text.into(),
        });
    }

    fn start(&self, token: usize) -> usize {
        self.tokens[token].1.start_offset as usize
    }

    fn end(&self, token: usize) -> usize {
        self.tokens[token].1.end_offset as usize
    }

    /// The first token that starts at `offset` or after it.
    fn token_from(&self, offset: u32) -> usize {
        self.tokens
            .partition_point(|(_, span)| span.start_offset < offset)
    }

    /// The last token that ends at `offset`.
    fn token_ending(&self, offset: u32) -> Option<usize> {
        let after = self
            .tokens
            .partition_point(|(_, span)| span.end_offset <= offset);
        let last = after.checked_sub(1)?;
        (self.tokens[last].1.end_offset == offset).then_some(last)
    }

    /// The bracket that the one at `close` closes.
    fn opener(&self, close: usize) -> Option<usize> {
        let mut depth = 0_usize;
        for at in (0..=close).rev() {
            match self.tokens[at].0 {
                Token::ParenClose | Token::BracketClose | Token::BraceClose => depth += 1,
                Token::ParenOpen | Token::BracketOpen | Token::BraceOpen => {
                    depth = depth.checked_sub(1)?;
                    if depth == 0 {
                        return Some(at);
                    }
                }
                _ => {}
            }
        }
        None
    }

    /// The first token of what the `[` at `bracket` slices: a name or a group in brackets, with
    /// every `.name`, `[..]` and `(..)` after it.
    fn sliced_from(&self, bracket: usize) -> usize {
        let mut at = bracket;
        while let Some(previous) = at.checked_sub(1) {
            match self.tokens[previous].0 {
                Token::ParenClose | Token::BracketClose | Token::BraceClose => {
                    let Some(open) = self.opener(previous) else {
                        return at;
                    };
                    let called =
                        matches!(self.tokens[open].0, Token::ParenOpen | Token::BracketOpen)
                            && open.checked_sub(1).is_some_and(|before| {
                                match self.tokens[before].0 {
                                    Token::Ident(word) => !matches!(
                                        word,
                                        "and"
                                            | "or"
                                            | "not"
                                            | "in"
                                            | "is"
                                            | "if"
                                            | "else"
                                            | "elif"
                                            | "do"
                                            | "set"
                                            | "with"
                                            | "for"
                                            | "filter"
                                            | "autoescape"
                                    ),
                                    Token::ParenClose
                                    | Token::BracketClose
                                    | Token::BraceClose
                                    | Token::Str(_)
                                    | Token::String(_) => true,
                                    _ => false,
                                }
                            });
                    if !called {
                        return open;
                    }
                    at = open;
                }
                Token::Ident(_) | Token::Int(_) | Token::Int128(_) => {
                    match previous.checked_sub(1) {
                        Some(dot) if matches!(self.tokens[dot].0, Token::Dot) => at = dot,
                        _ => return previous,
                    }
                }
                _ => return previous,
            }
        }
        at
    }

    fn statements(&mut self, body: &[Stmt<'_>], place: Place) -> Result<(), Failure> {
        body.iter()
            .try_for_each(|statement| self.statement(statement, place))
    }

    fn statement(&mut self, statement: &Stmt<'_>, place: Place) -> Result<(), Failure> {
        match statement {
            Stmt::Template(t) => self.statements(&t.children, place),
            Stmt::EmitRaw(_) => Ok(()),
            Stmt::EmitExpr(emit) => {
                // `{{ loop(x) }}` writes as it goes; what it writes is counted inside the loop.
                let again = matches!(&emit.expr, Expr::Call(call)
                    if matches!(&call.expr, Expr::Var(name) if name.id == "loop"));
                let kept = (place.captured || place.escaped) && !again;
                if kept {
                    // Inside the braces, before the first token of the expression.
                    let mut at = self.token_from(emit.span().start_offset);
                    while !matches!(self.tokens[at].0, Token::VariableStart) {
                        at += 1;
                    }
                    self.insert(self.start(at + 1), " __bounded_emit((");
                }
                self.expression(&emit.expr, place)?;
                if kept {
                    self.insert(emit.span().end_offset as usize, "))");
                }
                Ok(())
            }
            Stmt::ForLoop(f) => self.for_loop(f, place),
            Stmt::IfCond(c) => {
                self.expression(&c.expr, place)?;
                self.statements(&c.true_body, place)?;
                self.statements(&c.false_body, place)
            }
            Stmt::WithBlock(w) => {
                w.assignments
                    .iter()
                    .try_for_each(|(_, value)| self.expression(value, place))?;
                self.statements(&w.body, place)
            }
            Stmt::Set(s) => self.expression(&s.expr, place),
            Stmt::SetBlock(s) => {
                if let Some(filter) = &s.filter {
                    self.expression(filter, place)?;
                }
                let inside = Place {
                    captured: true,
                    ..place
                };
                self.statements(&s.body, inside)
            }
            Stmt::AutoEscape(a) => {
                self.expression(&a.enabled, place)?;
                let inside = Place {
                    escaped: true,
                    ..place
                };
                self.statements(&a.body, inside)
            }
            Stmt::FilterBlock(f) => {
                self.expression(&f.filter, place)?;
                let inside = Place {
                    captured: true,
                    ..place
                };
                self.statements(&f.body, inside)
            }
            Stmt::Do(d) => {
                self.expression(&d.call.expr, place)?;
                self.arguments(&d.call.args, place)
            }
        }
    }

    fn for_loop(&mut self, f: &ForLoop<'_>, place: Place) -> Result<(), Failure> {
        // What `loop()` gives may be kept, so a `recursive` loop counts all it writes.
        let captured = place.captured || f.recursive;
        let kept = text_per_turn(&f.body, captured);
        let mut first = None;
        if kept > 0 {
            let mut at = self.token_from(f.target.span().end_offset);
            while at < self.tokens.len() && !matches!(self.tokens[at].0, Token::Ident("in")) {
                at += 1;
            }
            if at + 1 < self.tokens.len() {
                first = Some(at + 1);
                self.insert(self.start(at + 1), " __bounded_turns((");
            }
        }
        self.expression(&f.iter, place)?;
        if let Some(first) = first {
            // The list ends where the tag does, or at the `if` or `recursive` of the loop.
            let mut depth = 0_usize;
            let mut at = first;
            while at < self.tokens.len() {
                match self.tokens[at].0 {
                    Token::ParenOpen | Token::BracketOpen | Token::BraceOpen => depth += 1,
                    Token::ParenClose | Token::BracketClose | Token::BraceClose => {
                        depth = depth.saturating_sub(1);
                    }
                    Token::BlockEnd => break,
                    Token::Ident("if" | "recursive") if depth == 0 => break,
                    _ => {}
                }
                at += 1;
            }
            self.insert(self.end(at - 1), format!("), {kept})"));
        }
        if let Some(filter) = &f.filter_expr {
            self.expression(filter, place)?;
        }
        let inside = Place {
            captured,
            recursion: if f.recursive { kept } else { 0 },
            ..place
        };
        self.statements(&f.body, inside)?;
        self.statements(&f.else_body, place)
    }

    fn expressions<'a, 'b: 'a>(
        &mut self,
        expressions: impl IntoIterator<Item = &'a Expr<'b>>,
        place: Place,
    ) -> Result<(), Failure> {
        expressions
            .into_iter()
            .try_for_each(|expression| self.expression(expression, place))
    }

    fn arguments(&mut self, args: &[CallArg<'_>], place: Place) -> Result<(), Failure> {
        args.iter().try_for_each(|arg| match arg {
            CallArg::Pos(value)
            | CallArg::Kwarg(_, value)
            | CallArg::PosSplat(value)
            | CallArg::KwargSplat(value) => self.expression(value, place),
        })
    }

    fn expression(&mut self, expression: &Expr<'_>, place: Place) -> Result<(), Failure> {
        match expression {
            Expr::Var(_) | Expr::Const(_) => Ok(()),
            Expr::Slice(s) => {
                let span = s.span();
                let bracket = self
                    .token_ending(span.end_offset)
                    .and_then(|close| self.opener(close));
                if let Some(bracket) = bracket {
                    let first = self.sliced_from(bracket);
                    self.insert(self.start(first), " __bounded_slice((");
                }
                self.expression(&s.expr, place)?;
                self.expressions([&s.start, &s.stop, &s.step].into_iter().flatten(), place)?;
                if bracket.is_some() {
                    self.insert(span.end_offset as usize, "))");
                }
                Ok(())
            }
            Expr::UnaryOp(u) => self.expression(&u.expr, place),
            Expr::BinOp(node) => match node.op {
                BinOpKind::Add => self.chain(node, Operator::Add, place),
                BinOpKind::Concat => self.chain(node, Operator::Concat, place),
                BinOpKind::Mul => self.chain(node, Operator::Mul, place),
                _ => {
                    self.expression(&node.left, place)?;
                    self.expression(&node.right, place)
                }
            },
            Expr::Compare(c) => {
                self.expression(&c.expr, place)?;
                self.expressions(c.ops.iter().map(|op| &op.expr), place)
            }
            Expr::IfExpr(i) => {
                self.expression(&i.true_expr, place)?;
                self.expression(&i.test_expr, place)?;
                self.expressions(&i.false_expr, place)
            }
            Expr::Filter(f) => {
                self.expressions(&f.expr, place)?;
                self.arguments(&f.args, place)
            }
            Expr::Test(t) => {
                self.expression(&t.expr, place)?;
                self.arguments(&t.args, place)
            }
            Expr::GetAttr(g) => self.expression(&g.expr, place),
            Expr::GetItem(g) => {
                self.expression(&g.expr, place)?;
                self.expression(&g.subscript_expr, place)
            }
            Expr::Call(call) => {
                self.expression(&call.expr, place)?;
                let again = place.recursion > 0
                    && matches!(&call.expr, Expr::Var(name) if name.id == "loop");
                let brackets = again
                    .then(|| self.token_ending(call.span().end_offset))
                    .flatten()
                    .and_then(|close| Some((self.opener(close)?, close)));
                if let Some((open, _)) = brackets {
                    self.insert(self.start(open + 1), " __bounded_turns((");
                }
                self.arguments(&call.args, place)?;
                if let Some((_, close)) = brackets {
                    let mut last = close - 1;
                    if matches!(self.tokens[last].0, Token::Comma) {
                        last -= 1;
                    }
                    self.insert(self.end(last), format!("), {})", place.recursion));
                }
                Ok(())
            }
            Expr::List(l) => self.expressions(&l.items, place),
            Expr::Tuple(t) => self.expressions(&t.items, place),
            Expr::Map(m) => self.expressions(m.keys.iter().chain(&m.values), place),
        }
    }

    /// `a ~ b ~ c` becomes one call, `__bounded_cat(a , b , c)`: a call inside a call for each
    /// term would pass the depth MiniJinja reads.
    fn chain(
        &mut self,
        node: &Spanned<BinOp<'_>>,
        operator: Operator,
        place: Place,
    ) -> Result<(), Failure> {
        let same = |op: BinOpKind| {
            matches!(
                (op, operator),
                (BinOpKind::Add, Operator::Add)
                    | (BinOpKind::Concat, Operator::Concat)
                    | (BinOpKind::Mul, Operator::Mul)
            )
        };
        let mut links = vec![node];
        let mut innermost = node;
        // Brackets around the left side make it start later than what holds it.
        while let Expr::BinOp(left) = &innermost.left {
            if !same(left.op) || left.span().start_offset != node.span().start_offset {
                break;
            }
            links.push(left);
            innermost = left;
        }
        if links.len() >= MAX_TERMS {
            return Err(Failure::Limit);
        }
        self.insert(
            node.span().start_offset as usize,
            format!(" {}(", operator.function()),
        );
        self.expression(&innermost.left, place)?;
        for link in links.into_iter().rev() {
            let mut at = self.token_from(link.left.span().end_offset);
            while at < self.tokens.len()
                && !matches!(self.tokens[at].0, Token::Plus | Token::Tilde | Token::Mul)
            {
                at += 1;
            }
            if at < self.tokens.len() {
                let (start, end) = (self.start(at), self.end(at));
                self.edits.push(Edit {
                    at: start,
                    cut: end - start,
                    text: ",".into(),
                });
            }
            self.expression(&link.right, place)?;
        }
        self.insert(node.span().end_offset as usize, ")");
        Ok(())
    }
}

/// `source` with the calls that measure what it builds.
pub(super) fn rewrite(source: &str) -> Result<String, Failure> {
    if source.contains(PREFIX) {
        return Err(Failure::Template(ErrorKind::SyntaxError));
    }
    let parsed = minijinja::machinery::parse(source, "<prompt>", Default::default())?;
    let tokens = minijinja::machinery::tokenize(source, false, Default::default())
        .collect::<Result<Vec<_>, _>>()?;
    let mut rewriter = Rewriter {
        tokens,
        edits: Vec::new(),
    };
    rewriter.statement(&parsed, Place::default())?;

    let mut edits = rewriter.edits;
    // Stable: at one place, what was added first stays outside.
    edits.sort_by_key(|edit| (edit.at, edit.cut));
    let mut written = String::with_capacity(source.len());
    let mut copied = 0;
    for edit in edits {
        written.push_str(&source[copied..edit.at]);
        written.push_str(&edit.text);
        copied = edit.at + edit.cut;
    }
    written.push_str(&source[copied..]);
    Ok(written)
}
