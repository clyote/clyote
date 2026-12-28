//! Which table each name of a query stands for, what SQL calls each table, and what is said of a
//! name that stands for none.

use std::collections::{BTreeMap, BTreeSet};

use clyote_core::transform::Tool;
use clyote_runtime::suggest::Asked;
use clyote_transform::TableName;

use super::{Place, Refusal, Table};

/// The most table names a refusal lists.
const LISTED_TABLES: usize = 40;

/// The three parts of the tables of a Pipeline, by the step that makes them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Part {
    Raw,
    Transformed,
    Enriched,
}

impl Part {
    pub(super) const ALL: [Self; 3] = [Self::Raw, Self::Transformed, Self::Enriched];

    /// The schema SQL reads the part under, which is also the folder of its tables.
    pub(super) const fn schema(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Transformed => "transformed",
            Self::Enriched => "enriched",
        }
    }

    /// The step whose tables these are.
    pub(super) const fn step(self) -> &'static str {
        match self {
            Self::Raw => "extract",
            Self::Transformed => "transform",
            Self::Enriched => "enrich",
        }
    }
}

impl Table {
    pub(super) fn part(&self) -> Part {
        match &self.place {
            Place::Stream { .. } => Part::Raw,
            Place::Stage {
                tool: Tool::Transform,
                ..
            } => Part::Transformed,
            Place::Stage {
                tool: Tool::Enrich, ..
            } => Part::Enriched,
        }
    }

    /// `namespace/name` of a stream that has a namespace, else the table's name.
    fn full(&self) -> String {
        match &self.place {
            Place::Stream { key } => clyote_core::commit::stream_label(key),
            Place::Stage { .. } => self.name.clone(),
        }
    }

    /// The stage that writes the table.
    pub(super) fn stage(&self) -> Option<&str> {
        match &self.place {
            Place::Stream { .. } => None,
            Place::Stage { id, .. } => Some(id),
        }
    }
}

/// Whether the engine can read a table under `name` with no quotes: a lower-case identifier.
pub(super) fn is_table_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// The two-part name SQL reads `table` by, one of `tables`: `namespace/name` where another stream
/// of the part has the same name, the destination's name where the table's own needs quotes and
/// that one does not, else its own.
pub(super) fn written(table: &Table, tables: &[Table]) -> TableName {
    let others = || {
        tables
            .iter()
            .filter(|other| other.part() == table.part() && other.place != table.place)
    };
    let name = if others().any(|other| other.name == table.name) {
        table.full()
    } else {
        match &table.alias {
            Some(alias)
                if !is_table_name(&table.name)
                    && is_table_name(alias)
                    && !others().any(|other| other.name == *alias) =>
            {
                alias.clone()
            }
            _ => table.name.clone(),
        }
    };
    TableName::within(table.part().schema(), name)
}

/// The tables of `among` that `name` stands for, and whether it is by the name the destination
/// gives them: a table's own name first, then its own name in another case where SQL cannot write
/// it without quotes, then the destination's.
fn matching<'a>(among: &[&'a Table], name: &str) -> (Vec<&'a Table>, bool) {
    let select = |wanted: &dyn Fn(&Table) -> bool| -> Vec<&'a Table> {
        among
            .iter()
            .copied()
            .filter(|table| wanted(table))
            .collect()
    };
    let mut found = select(&|table| table.name == name);
    if found.is_empty() {
        found =
            select(&|table| !is_table_name(&table.name) && table.name.eq_ignore_ascii_case(name));
    }
    // A table's own name wins over the name the destination gives another.
    if found.is_empty() {
        found = select(&|table| {
            table
                .alias
                .as_deref()
                .is_some_and(|alias| alias.eq_ignore_ascii_case(name))
        });
        let aliased = !found.is_empty();
        return (found, aliased);
    }
    (found, false)
}

/// The refusal of a name that two tables have. `written_as` is the name as the SQL has it.
fn ambiguous(
    written_as: &TableName,
    first: &Table,
    second: &Table,
    tables: &[Table],
    asked: Asked<'_>,
) -> Refusal {
    let (one, other) = (written(first, tables), written(second, tables));
    let advice = if one == other {
        "Two stages write it: give one of the tables another name.".to_owned()
    } else {
        format!(
            "Write {one} or {other}: {}",
            asked.rows_of(&one.to_string())
        )
    };
    Refusal::before(
        "CLY-QUERY-TABLE-AMBIGUOUS",
        format!(
            "`{written_as}` names both {} and {}. {advice}",
            first.label(),
            second.label()
        ),
    )
}

fn unknown(message: String) -> Refusal {
    Refusal::before("CLY-QUERY-TABLE-UNKNOWN", message)
}

/// The table a name with no schema stands for.
fn bare<'a>(tables: &'a [Table], name: &str, asked: Asked<'_>) -> Result<&'a Table, Refusal> {
    let among: Vec<&Table> = tables.iter().collect();
    let (found, aliased) = matching(&among, name);
    let table = match found.as_slice() {
        [table] => *table,
        [] => {
            let known: BTreeSet<&str> = tables
                .iter()
                .map(|table| table.name.as_str())
                .filter(|name| is_table_name(name))
                .collect();
            let listed: Vec<&str> = known.into_iter().take(LISTED_TABLES).collect();
            return Err(unknown(format!(
                "No table is named `{name}`. This Pipeline's tables: {}.",
                listed.join(", ")
            )));
        }
        [first, second, ..] => {
            return Err(ambiguous(
                &TableName::bare(name),
                first,
                second,
                tables,
                asked,
            ));
        }
    };
    if !aliased && !is_table_name(&table.name) {
        let two_part = written(table, tables).to_string();
        return Err(unknown(format!(
            "SQL reads a table by a lower-case name of letters, digits and `_`, and {} has another. Write {two_part}: {}",
            table.label(),
            asked.rows_of(&two_part)
        )));
    }
    Ok(table)
}

/// The table `schema.name` stands for: a part and a table of it.
fn within<'a>(
    tables: &'a [Table],
    schema: &str,
    name: &str,
    asked: Asked<'_>,
) -> Result<&'a Table, Refusal> {
    let of_part = |part: Part| -> Vec<&'a Table> {
        tables.iter().filter(|table| table.part() == part).collect()
    };
    let named = TableName::within(schema, name);
    // The tables of `part` that `name` stands for, `namespace/name` before the rest.
    let find = |part: Part| -> Vec<&'a Table> {
        let among = of_part(part);
        let full: Vec<&Table> = among
            .iter()
            .copied()
            .filter(|table| table.full() == name && table.name != name)
            .collect();
        if full.is_empty() {
            matching(&among, name).0
        } else {
            full
        }
    };
    let rows_of = |table: &Table| asked.rows_of(&written(table, tables).to_string());

    if let Some(part) = Part::ALL.into_iter().find(|part| part.schema() == schema) {
        return match find(part).as_slice() {
            [table] => Ok(table),
            [first, second, ..] => Err(ambiguous(&named, first, second, tables, asked)),
            [] => {
                let elsewhere = Part::ALL
                    .into_iter()
                    .find_map(|other| find(other).first().copied());
                Err(unknown(match elsewhere {
                    Some(table) => format!(
                        "No table is named `{named}`; it is `{}`: {}",
                        written(table, tables),
                        rows_of(table)
                    ),
                    None => format!(
                        "No table is named `{named}`. This lists the tables: {}",
                        asked.list()
                    ),
                }))
            }
        };
    }
    // The step for the part it makes: not a second word for it, so it is said and not taken.
    if let Some(part) = Part::ALL.into_iter().find(|part| part.step() == schema) {
        let example = find(part)
            .first()
            .copied()
            .or_else(|| of_part(part).first().copied());
        let words = format!(
            "`{schema}` is a step; its tables are in `{}`",
            part.schema()
        );
        return Err(unknown(match example {
            Some(table) => format!("{words}: {}", rows_of(table)),
            None => format!(
                "{words}, and this Pipeline has none there. This lists the tables: {}",
                asked.list()
            ),
        }));
    }
    // `namespace.stream`, which SQL reads as one quoted name of `raw`.
    let namespaced = of_part(Part::Raw).into_iter().find(|table| {
        table
            .full()
            .eq_ignore_ascii_case(&format!("{schema}/{name}"))
    });
    Err(unknown(match namespaced {
        Some(table) => {
            let two_part = TableName::within(Part::Raw.schema(), table.full()).to_string();
            format!(
                "No table is named `{named}`; {} is `{two_part}`: {}",
                table.label(),
                asked.rows_of(&two_part)
            )
        }
        None => format!(
            "No table is named `{named}`. This lists the tables: {}",
            asked.list()
        ),
    }))
}

/// The table each name the SQL reads stands for.
pub(super) fn chosen<'a>(
    tables: &'a [Table],
    named: &BTreeSet<TableName>,
    asked: Asked<'_>,
) -> Result<BTreeMap<TableName, &'a Table>, Refusal> {
    named
        .iter()
        .map(|name| {
            let table = match &name.schema {
                None => bare(tables, &name.table, asked)?,
                Some(schema) => within(tables, schema, &name.table, asked)?,
            };
            Ok((name.clone(), table))
        })
        .collect()
}
