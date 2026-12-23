//! `where`: the condition of a stream of a database, which reads only the rows it keeps.
//!
//! The database runs the condition, so it is held to choosing rows. It is read here in the grammar
//! of the source, every token and every node of it must be on a list, and what is sent is the
//! parser's own print of it, read and checked a second time. A source says what it takes with
//! [`SourceAdapter::where_rules`](super::SourceAdapter::where_rules).

use serde_json::{Value, json};
use sqlparser::ast::{
    BinaryOperator, DataType, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments,
    ObjectName, ObjectNamePart, UnaryOperator, Value as Literal,
};
use sqlparser::dialect::Dialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer, Whitespace};

pub use sqlparser::dialect as grammar;

use super::SourceDocumentPlan;
use crate::execution::{ExecutionError, ExecutionPlan, SourceRefusal};
use crate::{Diagnostic, diagnostic};

/// The stream field of a Pipeline, and the field of a stream's query plan.
pub const FIELD: &str = "where";
/// The longest condition a Pipeline writes.
pub const MAX_CHARS: usize = 2_000;
/// The deepest tree a condition makes.
const MAX_DEPTH: usize = 200;

pub const CODE_INVALID: &str = "CLY-WHERE-INVALID";
pub const CODE_UNSUPPORTED: &str = "CLY-WHERE-UNSUPPORTED";
pub const CODE_REFUSED: &str = "CLY-WHERE-REFUSED-BY-SOURCE";

/// What `--plan` and `show pipeline` add for a stream that resumes a cursor.
pub const RESUMED_NOTICE: &str = "A changed where does not bring back rows the cursor has passed; reset the stream's state to read them.";

/// What a source takes in a `where`. The lists are of what its server has built in: a name it
/// does not know would call a function a user of the database wrote.
#[derive(Clone, Copy, Debug)]
pub struct WhereRules {
    /// The grammar the server reads a statement with.
    pub grammar: fn() -> Box<dyn Dialect>,
    /// The characters that open a quoted name.
    pub identifier_quotes: &'static [char],
    /// Whether `N'...'` is a string.
    pub national_strings: bool,
    /// Whether `||` joins two texts.
    pub concat_bars: bool,
    /// Whether `value::type` is a cast.
    pub double_colon: bool,
    /// Whether a string may hold a quote, written twice.
    pub quote_in_string: bool,
    /// The functions a condition calls, in lower case. None reads a file, the network, a lock or
    /// a session, waits, changes anything, or makes a value much larger than what it was given.
    pub functions: &'static [&'static str],
    /// The names among them that are also written with no parentheses.
    pub bare_functions: &'static [&'static str],
}

const NOT_ONE: &str = "where must be one condition: columns, values, comparisons, AND, OR, NOT, IN, BETWEEN, LIKE, IS NULL and plain functions.";
const AMBIGUOUS: &str = "where cannot be sent as it was read. Write a simpler string or name; a quote inside N'...' is one that is not.";
const SUBQUERY: &str = "A subquery is not read in where. Read from a view that joins the tables.";
const COMPOUND: &str = "Name a column alone: no table, schema or field name before or after it.";
const FUNCTION: &str = "where calls a function that is not on the list of plain functions of this source. Read from a view that computes the value.";
const AGGREGATE: &str = "where chooses rows one at a time: no aggregate or window function.";
const PLACEHOLDER: &str = "where takes no placeholder or variable: write the value itself.";
const COMMENT: &str = "where takes no comment.";
const TOKEN: &str = "where holds a character or a form that is not read here, such as a dollar quote, a prefixed string or an operator of one server.";
const NAME: &str = "A name in where holds letters, digits and _; quote one with other characters as the source quotes names. Variables are not read.";
const TYPE: &str =
    "where casts only to a plain built-in type, such as text, integer, numeric, date or timestamp.";

fn read(text: &str, rules: &WhereRules) -> Result<Expr, &'static str> {
    let dialect = (rules.grammar)();
    let tokens = Tokenizer::new(dialect.as_ref(), text)
        .tokenize()
        .map_err(|_| "where does not read: a quote or a comment is not closed.")?;
    check_tokens(&tokens, rules)?;
    let mut parser = Parser::new(dialect.as_ref()).with_tokens(tokens);
    let expr = parser.parse_expr().map_err(|_| NOT_ONE)?;
    if parser.peek_token().token != Token::EOF {
        return Err(NOT_ONE);
    }
    check_tree(&expr, rules)?;
    Ok(expr)
}

/// The condition as it is sent to the database, or the rule that refuses `text`. The message
/// never holds the text.
///
/// # Errors
/// The rule `text` breaks.
pub fn sent(text: &str, rules: &WhereRules) -> Result<String, &'static str> {
    if text.trim().is_empty() {
        return Err("where is empty. Write one condition, or remove the key.");
    }
    if text.chars().count() > MAX_CHARS {
        return Err("where is longer than 2000 characters. Read from a view that holds it.");
    }
    if text
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\t' | '\n' | '\r'))
    {
        return Err("where holds a control character.");
    }
    // Servers disagree on what it does in a string, so parser and server could read other tokens.
    if text.contains('\\') {
        return Err("where takes no backslash. For LIKE, name another character with ESCAPE.");
    }
    let expr = read(text, rules)?;
    let printed = expr.to_string();
    // The printer must give back what was read: it prints some literals as another value.
    if read(&printed, rules).map_err(|_| AMBIGUOUS)? != expr {
        return Err(AMBIGUOUS);
    }
    Ok(printed)
}

fn plain_name(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn check_tokens(tokens: &[Token], rules: &WhereRules) -> Result<(), &'static str> {
    for token in tokens {
        match token {
            Token::Whitespace(Whitespace::Space | Whitespace::Newline | Whitespace::Tab) => {}
            Token::Whitespace(_) => return Err(COMMENT),
            Token::Word(word) => match word.quote_style {
                None if !plain_name(&word.value) => return Err(NAME),
                Some(quote) if !rules.identifier_quotes.contains(&quote) => return Err(NAME),
                _ => {}
            },
            Token::SingleQuotedString(value) => {
                if !rules.quote_in_string && value.contains('\'') {
                    return Err("This source takes no quote inside a string in where.");
                }
            }
            Token::NationalStringLiteral(_) if rules.national_strings => {}
            Token::Number(_, _)
            | Token::Comma
            | Token::LParen
            | Token::RParen
            | Token::Period
            | Token::Eq
            | Token::Neq
            | Token::Lt
            | Token::Gt
            | Token::LtEq
            | Token::GtEq
            | Token::Plus
            | Token::Minus
            | Token::Mul
            | Token::Div
            | Token::Mod
            | Token::EOF => {}
            Token::StringConcat if rules.concat_bars => {}
            Token::StringConcat => return Err("|| is not read here: use OR, or CONCAT."),
            Token::DoubleColon if rules.double_colon => {}
            Token::SemiColon => {
                return Err("where is one condition, not statements: remove the semicolon.");
            }
            Token::Placeholder(_) | Token::Question => return Err(PLACEHOLDER),
            Token::DoubleQuotedString(_) => {
                return Err(
                    "Write a string in single quotes: double quotes are not one in where here.",
                );
            }
            _ => return Err(TOKEN),
        }
    }
    Ok(())
}

/// Whether the top of the tree is a condition, not a value.
fn is_condition(mut expr: &Expr) -> bool {
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    match expr {
        Expr::BinaryOp { op, .. } => matches!(
            op,
            BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::Gt
                | BinaryOperator::LtEq
                | BinaryOperator::GtEq
                | BinaryOperator::And
                | BinaryOperator::Or
        ),
        Expr::UnaryOp { op, .. } => matches!(op, UnaryOperator::Not),
        Expr::Value(value) => matches!(value.value, Literal::Boolean(_)),
        Expr::Identifier(_)
        | Expr::Function(_)
        | Expr::Case { .. }
        | Expr::Cast { .. }
        | Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsNotTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsNotFalse(_)
        | Expr::IsDistinctFrom(_, _)
        | Expr::IsNotDistinctFrom(_, _)
        | Expr::InList { .. }
        | Expr::Between { .. }
        | Expr::Like { .. }
        | Expr::ILike { .. } => true,
        _ => false,
    }
}

/// Every node of the tree is one of the list. Walked with its own stack: a long chain of
/// operators makes a deep tree.
fn check_tree(root: &Expr, rules: &WhereRules) -> Result<(), &'static str> {
    let mut open = vec![(root, 1_usize)];
    while let Some((expr, depth)) = open.pop() {
        if depth > MAX_DEPTH {
            return Err("where chains too many operators. Use IN for a list of values.");
        }
        let children: Vec<&Expr> = match expr {
            Expr::Identifier(_) => Vec::new(),
            Expr::Value(value) => match value.value {
                Literal::Number(..)
                | Literal::SingleQuotedString(_)
                | Literal::NationalStringLiteral(_)
                | Literal::Boolean(_)
                | Literal::Null => Vec::new(),
                _ => return Err(TOKEN),
            },
            Expr::Nested(inner)
            | Expr::IsNull(inner)
            | Expr::IsNotNull(inner)
            | Expr::IsTrue(inner)
            | Expr::IsNotTrue(inner)
            | Expr::IsFalse(inner)
            | Expr::IsNotFalse(inner) => vec![inner],
            Expr::IsDistinctFrom(left, right) | Expr::IsNotDistinctFrom(left, right) => {
                vec![left, right]
            }
            Expr::InList { expr, list, .. } => std::iter::once(&**expr).chain(list).collect(),
            Expr::Between {
                expr, low, high, ..
            } => vec![expr, low, high],
            Expr::BinaryOp { left, op, right } => match op {
                BinaryOperator::Plus
                | BinaryOperator::Minus
                | BinaryOperator::Multiply
                | BinaryOperator::Divide
                | BinaryOperator::Modulo
                | BinaryOperator::StringConcat
                | BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::Gt
                | BinaryOperator::LtEq
                | BinaryOperator::GtEq
                | BinaryOperator::And
                | BinaryOperator::Or => vec![left, right],
                _ => return Err(TOKEN),
            },
            Expr::UnaryOp { op, expr } => match op {
                // Printed as `-'`, which a driver that scans the statement for parameters takes
                // as the start of a comment: it would then rewrite a later string.
                UnaryOperator::Minus if is_quoted(expr) => return Err(NOT_ONE),
                UnaryOperator::Not | UnaryOperator::Minus | UnaryOperator::Plus => vec![expr],
                _ => return Err(TOKEN),
            },
            Expr::Like {
                any: false,
                expr,
                pattern,
                ..
            }
            | Expr::ILike {
                any: false,
                expr,
                pattern,
                ..
            } => vec![expr, pattern],
            Expr::Cast {
                expr,
                data_type,
                array: false,
                format: None,
                ..
            } => {
                if !plain_type(data_type) {
                    return Err(TYPE);
                }
                vec![expr]
            }
            Expr::TypedString(typed) => {
                if !plain_type(&typed.data_type)
                    || !matches!(typed.value.value, Literal::SingleQuotedString(_))
                {
                    return Err(TYPE);
                }
                Vec::new()
            }
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => operand
                .iter()
                .chain(else_result)
                .map(|part| &**part)
                .chain(
                    conditions
                        .iter()
                        .flat_map(|when| [&when.condition, &when.result]),
                )
                .collect(),
            Expr::Interval(interval) => vec![&interval.value],
            Expr::Extract { expr, .. } | Expr::Ceil { expr, .. } | Expr::Floor { expr, .. } => {
                vec![expr]
            }
            Expr::Position { expr, r#in } => vec![expr, r#in],
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => std::iter::once(expr)
                .chain(substring_from)
                .chain(substring_for)
                .map(|part| &**part)
                .collect(),
            Expr::Trim {
                expr,
                trim_what,
                trim_characters,
                ..
            } => std::iter::once(expr)
                .chain(trim_what)
                .map(|part| &**part)
                .chain(trim_characters.iter().flatten())
                .collect(),
            Expr::Function(function) => arguments(function, rules)?,
            Expr::Subquery(_) | Expr::InSubquery { .. } | Expr::Exists { .. } => {
                return Err(SUBQUERY);
            }
            Expr::CompoundIdentifier(_)
            | Expr::CompoundFieldAccess { .. }
            | Expr::JsonAccess { .. } => return Err(COMPOUND),
            _ => return Err(NOT_ONE),
        };
        open.extend(children.into_iter().map(|child| (child, depth + 1)));
    }
    if is_condition(root) {
        Ok(())
    } else {
        Err("where must be a condition that is true or false for each row, not a value.")
    }
}

/// Whether the print of `expr` starts with a quote.
fn is_quoted(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(name) => name.quote_style.is_some(),
        Expr::Value(value) => matches!(value.value, Literal::SingleQuotedString(_)),
        _ => false,
    }
}

/// The name of a name that is one unquoted word, in lower case.
fn single_word(name: &ObjectName) -> Option<String> {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(word)] if word.quote_style.is_none() => {
            Some(word.value.to_ascii_lowercase())
        }
        _ => None,
    }
}

/// The arguments of a call of a listed function, written in its plain form.
fn arguments<'a>(
    function: &'a Function,
    rules: &WhereRules,
) -> Result<Vec<&'a Expr>, &'static str> {
    let name = single_word(&function.name).ok_or(FUNCTION)?;
    let name = name.as_str();
    if function.over.is_some()
        || function.filter.is_some()
        || matches!(
            name,
            "count" | "sum" | "avg" | "min" | "max" | "array_agg" | "string_agg" | "group_concat"
        )
    {
        return Err(AGGREGATE);
    }
    if function.uses_odbc_syntax
        || !matches!(function.parameters, FunctionArguments::None)
        || function.null_treatment.is_some()
        || !function.within_group.is_empty()
    {
        return Err(FUNCTION);
    }
    match &function.args {
        FunctionArguments::None if rules.bare_functions.contains(&name) => Ok(Vec::new()),
        FunctionArguments::List(list)
            if (rules.functions.contains(&name)
                || list.args.is_empty() && rules.bare_functions.contains(&name))
                && list.duplicate_treatment.is_none()
                && list.clauses.is_empty() =>
        {
            list.args
                .iter()
                .map(|argument| match argument {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Ok(expr),
                    _ => Err(FUNCTION),
                })
                .collect()
        }
        _ => Err(FUNCTION),
    }
}

fn plain_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Character(_)
        | DataType::Char(_)
        | DataType::CharacterVarying(_)
        | DataType::CharVarying(_)
        | DataType::Varchar(_)
        | DataType::Nvarchar(_)
        | DataType::Text
        | DataType::String(_)
        | DataType::Uuid
        | DataType::Numeric(_)
        | DataType::Decimal(_)
        | DataType::Dec(_)
        | DataType::BigNumeric(_)
        | DataType::BigDecimal(_)
        | DataType::Float(_)
        | DataType::Float4
        | DataType::Float8
        | DataType::Float64
        | DataType::Real
        | DataType::Double(_)
        | DataType::DoublePrecision
        | DataType::TinyInt(_)
        | DataType::SmallInt(_)
        | DataType::Int2(_)
        | DataType::Int(_)
        | DataType::Int4(_)
        | DataType::Int8(_)
        | DataType::Int64
        | DataType::Integer(_)
        | DataType::BigInt(_)
        | DataType::Signed
        | DataType::SignedInteger
        | DataType::Unsigned
        | DataType::UnsignedInteger
        | DataType::Bit(_)
        | DataType::Bool
        | DataType::Boolean
        | DataType::Date
        | DataType::Time(..)
        | DataType::Datetime(_)
        | DataType::Timestamp(..)
        | DataType::Interval { .. } => true,
        DataType::Custom(name, _) => matches!(
            single_word(name).as_deref(),
            Some("datetime2" | "datetimeoffset" | "smalldatetime" | "money" | "uniqueidentifier")
        ),
        _ => false,
    }
}

/// Check the `where` of each stream of `pipeline` against what the source takes, and put what is
/// sent in the stream's query plan. `plan.selected_streams` is in the order of `pipeline.streams`.
///
/// # Errors
/// `CLY-WHERE-UNSUPPORTED` for a source with no rules, for change capture and for a stream whose
/// plan cannot hold it, and `CLY-WHERE-INVALID` for a text the rules refuse.
pub fn apply(
    rules: Option<WhereRules>,
    pipeline: &Value,
    plan: &mut SourceDocumentPlan,
) -> Result<(), Vec<Diagnostic>> {
    let Some(streams) = pipeline.get("streams").and_then(Value::as_array) else {
        return Ok(());
    };
    let change_capture = pipeline["config"]["replication_method"] == "cdc";
    let mut errors = Vec::new();
    for (position, stream) in streams.iter().enumerate() {
        let Some(written) = stream.get(FIELD) else {
            continue;
        };
        let path = format!("/streams/{position}/{FIELD}");
        let mut refuse = |code, message| {
            errors.push(diagnostic(code, "pipeline", path.clone(), message));
        };
        let Some(rules) = &rules else {
            refuse(
                CODE_UNSUPPORTED,
                "where reads only some rows of a database table, and this source is not one. Remove it, or filter with a transform stage.",
            );
            continue;
        };
        if change_capture {
            refuse(
                CODE_UNSUPPORTED,
                "where does not apply to change capture: a row that stops matching would look unchanged. Remove it, or set replication_method: standard.",
            );
            continue;
        }
        let Some(text) = written.as_str() else {
            refuse(CODE_INVALID, "where is one condition, written as text.");
            continue;
        };
        let condition = match sent(text, rules) {
            Ok(condition) => condition,
            Err(message) => {
                refuse(CODE_INVALID, message);
                continue;
            }
        };
        // A condition that found no plan would read every row.
        let query = plan.selected_streams.get(position).and_then(|selected| {
            plan.adapter_plan
                .get_mut("queries")?
                .get_mut(selected.source_index)?
                .as_object_mut()
        });
        match query {
            Some(query) => {
                query.insert(FIELD.to_owned(), json!(condition));
            }
            None => refuse(
                CODE_UNSUPPORTED,
                "This source cannot apply where to this stream. Remove it.",
            ),
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// The Pipeline as a source compiles it: it refuses a key it does not know, and [`apply`] reads
/// this one.
pub(crate) fn without(mut pipeline: Value) -> Value {
    let streams = pipeline.get_mut("streams").and_then(Value::as_array_mut);
    for stream in streams.into_iter().flatten() {
        if let Some(stream) = stream.as_object_mut() {
            stream.remove(FIELD);
        }
    }
    pipeline
}

/// The condition of the stream a query plan reads.
#[must_use]
pub fn condition(query: &Value) -> Option<&str> {
    query.get(FIELD).and_then(Value::as_str)
}

/// Whether any stream of these query plans has a `where`.
#[must_use]
pub fn in_use(queries: &[Value]) -> bool {
    queries.iter().any(|query| condition(query).is_some())
}

/// The `WHERE` of a read: the stream's `condition`, in parentheses, beside the read's `own`.
#[must_use]
pub fn clause(condition: Option<&str>, own: Option<&str>) -> String {
    match (condition, own) {
        (None, None) => String::new(),
        (Some(condition), None) => format!(" WHERE ({condition})"),
        (None, Some(own)) => format!(" WHERE {own}"),
        (Some(condition), Some(own)) => format!(" WHERE ({condition}) AND {own}"),
    }
}

/// The database refused to read `table` with its condition. Its own message is not kept: it can
/// quote the condition.
#[must_use]
pub fn refused(table: &str) -> ExecutionError {
    ExecutionError::SourceRefused(SourceRefusal {
        code: CODE_REFUSED,
        detail: format!("Table {table}."),
    })
}

/// Say that the read of `table` starts at a saved cursor, so the condition chooses only among the
/// rows past it.
pub fn note_resumed(table: &str) {
    super::warnings::note(format!("Table {table}: {RESUMED_NOTICE}"));
}

/// A stream that reads only some rows.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Filtered {
    pub stream: String,
    /// The condition as it is sent.
    #[serde(rename = "where")]
    pub condition: String,
    #[serde(skip)]
    pub incremental: bool,
}

/// The selected streams of `plan` that have a `where`.
#[must_use]
pub fn described(plan: &ExecutionPlan) -> Vec<Filtered> {
    let Some(queries) = plan
        .source_adapter_plan()
        .and_then(|plan| plan.get("queries"))
    else {
        return Vec::new();
    };
    plan.selected_stream_descriptors()
        .iter()
        .filter_map(|stream| {
            Some(Filtered {
                stream: crate::commit::stream_label(&stream.stream_key),
                condition: condition(queries.get(stream.source_index)?)?.to_owned(),
                incremental: stream.source_mode == crate::commit::SourceSyncMode::Incremental,
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "../../tests/unit/sources/row_filter/tests.rs"]
mod tests;
