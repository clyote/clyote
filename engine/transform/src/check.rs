//! Checks that run before the engine sees a query: one `SELECT`, and only supplied relations.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use datafusion::common::TableReference;
use datafusion::sql::parser::Statement;
use datafusion::sql::resolve::resolve_table_references;
use datafusion::sql::sqlparser::ast::{
    Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Statement as SqlStatement,
    UnaryOperator, Value, visit_expressions,
};

use crate::{PlanError, TableName, TransformError};

/// Accepts one `SELECT` whose every table reference is a relation the caller supplied.
///
/// A file path or a URL in `FROM` is a table reference that is never supplied, so it is rejected
/// here as a missing relation. A `COPY`, `CREATE`, `INSERT` or `SET` is rejected as an SQL error.
pub(crate) fn check(
    output: &str,
    sql: &str,
    relations: &BTreeSet<&str>,
) -> Result<(), TransformError> {
    classify(output, sql, relations).map_err(|error| match error {
        PlanError::Syntax { output, message } => TransformError::Sql { output, message },
        PlanError::MissingRelation { output, relation } => {
            TransformError::MissingRelation { output, relation }
        }
        // `classify` returns no other variant.
        PlanError::Plan { output, message } | PlanError::Engine { output, message } => {
            TransformError::Sql { output, message }
        }
    })
}

/// [`check`], with the failure kind kept: a statement that does not parse or is not one `SELECT`
/// is [`PlanError::Syntax`], a relation the caller did not supply is
/// [`PlanError::MissingRelation`], and a function given a number it refuses is
/// [`PlanError::Plan`]. The messages are bounded in length.
pub(crate) fn classify(
    output: &str,
    sql: &str,
    relations: &BTreeSet<&str>,
) -> Result<(), PlanError> {
    for reference in references(output, sql)? {
        match &reference {
            TableReference::Bare { table } if relations.contains(table.as_ref()) => {}
            other => {
                return Err(PlanError::MissingRelation {
                    output: output.to_string(),
                    relation: other.to_string(),
                });
            }
        }
    }
    check_numbers(output, sql)
}

/// Whether the SQL calls `html_to_markdown` or `chunk_text`, so its query reads in small pieces.
/// SQL that is not one `SELECT` calls neither: it is refused where it is planned.
pub(crate) fn calls_text_functions(sql: &str) -> bool {
    let Ok(Statement::Statement(statement)) = select("", sql) else {
        return false;
    };
    visit_expressions(statement.as_ref(), |expression| {
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        let name = function.name.0.last().and_then(|part| part.as_ident());
        match name {
            Some(name)
                if crate::text_functions::NAMES
                    .iter()
                    .any(|known| name.value.eq_ignore_ascii_case(known)) =>
            {
                ControlFlow::Break(())
            }
            _ => ControlFlow::Continue(()),
        }
    })
    .is_break()
}

/// Refuses a `size` or an `overlap` of `chunk_text` that is written in the SQL and is out of
/// range. Planning refuses them too, but a query over columns that are not declared is not planned
/// before it runs.
fn check_numbers(output: &str, sql: &str) -> Result<(), PlanError> {
    let statement = select(output, sql)?;
    let Statement::Statement(inner) = &statement else {
        return Ok(());
    };
    let found = visit_expressions(inner.as_ref(), |expression| {
        let Expr::Function(function) = expression else {
            return ControlFlow::Continue(());
        };
        let FunctionArguments::List(list) = &function.args else {
            return ControlFlow::Continue(());
        };
        if !function.name.to_string().eq_ignore_ascii_case("chunk_text") || list.args.len() != 3 {
            return ControlFlow::Continue(());
        }
        let written = |at: usize| match &list.args[at] {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(argument)) => number(argument),
            _ => None,
        };
        match crate::chunk::check(written(1), written(2)) {
            Ok(()) => ControlFlow::Continue(()),
            Err(why) => ControlFlow::Break(why),
        }
    });
    match found {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(why) => Err(PlanError::Plan {
            output: output.to_string(),
            message: why.to_owned(),
        }),
    }
}

/// The whole number an expression is written as, with or without a minus.
fn number(expression: &Expr) -> Option<i64> {
    match expression {
        Expr::Value(value) => match &value.value {
            Value::Number(digits, _) => digits.to_string().parse().ok(),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => number(expr).map(i64::saturating_neg),
        _ => None,
    }
}

/// `reference` as a table of the default schema or of a named one. A name that says a catalog is
/// a table nobody supplies.
pub(crate) fn table_name(output: &str, reference: &TableReference) -> Result<TableName, PlanError> {
    match reference {
        TableReference::Bare { table } => Ok(TableName::bare(table.as_ref())),
        TableReference::Partial { schema, table } => {
            Ok(TableName::within(schema.as_ref(), table.as_ref()))
        }
        TableReference::Full { .. } => Err(PlanError::MissingRelation {
            output: output.to_string(),
            relation: reference.to_string(),
        }),
    }
}

/// The one `SELECT` that `sql` is. A statement that does not parse or is not one `SELECT` is
/// [`PlanError::Syntax`].
fn select(output: &str, sql: &str) -> Result<Statement, PlanError> {
    let sql_error = |message: String| PlanError::Syntax {
        output: output.to_string(),
        message: crate::engine::printable(&message, crate::engine::MAX_MESSAGE_BYTES),
    };

    let mut statements = crate::dialect::parse(sql).map_err(|e| sql_error(e.to_string()))?;
    if statements.len() != 1 {
        return Err(sql_error(format!(
            "expected one statement, found {}",
            statements.len()
        )));
    }
    let statement = statements.pop_front().expect("exactly one statement");
    match &statement {
        Statement::Statement(inner) if matches!(inner.as_ref(), SqlStatement::Query(_)) => {}
        _ => {
            return Err(sql_error(
                "only a single SELECT query is allowed".to_string(),
            ));
        }
    }

    Ok(statement)
}

/// The table references of one `SELECT`, without its common table expressions. A statement that
/// does not parse or is not one `SELECT` is [`PlanError::Syntax`].
pub(crate) fn references(output: &str, sql: &str) -> Result<Vec<TableReference>, PlanError> {
    let statement = select(output, sql)?;
    let (references, _common_table_expressions) = resolve_table_references(&statement, true)
        .map_err(|e| PlanError::Syntax {
            output: output.to_string(),
            message: crate::engine::printable(&e.to_string(), crate::engine::MAX_MESSAGE_BYTES),
        })?;
    Ok(references)
}
