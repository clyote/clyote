//! What `create source` reads of the API before it writes the draft: where the records are, how
//! the API pages and what a record holds, as the guided `create pipeline` does (see `probe`). The
//! draft is published once, with what was found, and a read that fails never loses it.
use crate::commands::log;
use crate::commands::pipeline::{
    Problem,
    probe::{self, MAX_PROBED_STREAMS, Scratch, Told, Unread},
    quote, source_flags,
};
use crate::commands::values::ValueDescription;
use clyote_core::product::command::CLI;
use clyote_runtime::view;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;

use super::records::{Shown, against_document, records_field, records_of};

/// How `create source` treats the API of its draft.
#[derive(Clone, Default)]
pub(crate) struct Api {
    /// Contact nothing.
    pub(crate) offline: bool,
    /// The values the API is read with, as `detect pagination` takes them.
    pub(crate) source_value: Vec<String>,
    pub(crate) source_secret: Vec<String>,
    /// The streams whose records path comes from an OpenAPI document, each with whether the
    /// document has a list there. The first page is compared with it.
    pub(crate) documented: BTreeMap<String, bool>,
}

/// What was found for one stream.
#[derive(Default)]
struct Found {
    name: String,
    /// What the draft now says of the stream; `null` for what it does not say.
    records_path: Value,
    pagination: Value,
    /// The number of properties of the schema.
    schema: Value,
    /// The fields that could each hold the records.
    lists: Vec<String>,
    /// Where the OpenAPI document put the records, when the page has them elsewhere.
    in_document: Option<Vec<String>>,
    /// The response shows more pages than a pagination was found for.
    more_pages: bool,
    /// The response is a web page, so the stream reads it whole.
    web_page: bool,
    /// What could not be read, and why.
    problems: Vec<String>,
}

/// The draft after the API was read, and what is still to do.
pub(crate) struct Looked {
    pub(crate) yaml: String,
    streams: Vec<Found>,
    /// The streams past the most that are read.
    others: Vec<String>,
    /// The values the manifest asks for and no flag gave: nothing was read.
    lacking: Vec<ValueDescription>,
    /// The document names no server: nothing was read.
    no_server: bool,
    /// The `--source-value` and `--source-secret` given, as words of a command.
    given: String,
}

/// Read the API of the draft `yaml` of manifest `id` and complete it, unless `--offline`. A target
/// that could not be written is refused first, so that no request is sent for nothing. With
/// `report` the lines of the reading are left to the report.
pub(crate) fn before_writing(
    api: &Api,
    id: &str,
    yaml: &str,
    target: &Path,
    force: bool,
    plan: bool,
    report: bool,
) -> Result<Option<Looked>, Vec<Problem>> {
    super::create::check_id(id)?;
    if api.offline {
        return Ok(None);
    }
    if !plan {
        super::create::check_target(target, force)?;
    }
    look(api, id, yaml, report).map(Some)
}

/// A step of the reading that failed for a reason of this machine.
fn unstaged(message: String) -> Vec<Problem> {
    vec![Problem::new(
        "CLY-MANIFEST-WRITE-FAILED",
        "manifest",
        "",
        message,
    )]
}

fn look(api: &Api, id: &str, yaml: &str, report: bool) -> Result<Looked, Vec<Problem>> {
    let document = clyote_core::parse_config_yaml(yaml.as_bytes())
        .map_err(|_| unstaged("the draft is not YAML".to_owned()))?;
    let names: Vec<String> = document["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|stream| stream["name"].as_str().map(str::to_owned))
        .collect();
    let mut given = String::new();
    for (flag, texts) in [
        ("--source-value", &api.source_value),
        ("--source-secret", &api.source_secret),
    ] {
        for text in texts {
            given.push_str(&format!(" {flag} {}", quote(text)));
        }
    }
    let mut looked = Looked {
        yaml: yaml.to_owned(),
        streams: Vec::new(),
        others: names.iter().skip(MAX_PROBED_STREAMS).cloned().collect(),
        lacking: Vec::new(),
        no_server: document["base_url"] == super::openapi::NO_SERVER,
        given,
    };
    if looked.no_server {
        return Ok(looked);
    }
    crate::register_for_validation().map_err(|failure| unstaged(failure.to_string()))?;
    let ((config, secrets), lacking) =
        source_flags(id, &document, &api.source_value, &api.source_secret)?;
    if !lacking.is_empty() {
        looked.lacking = lacking;
        return Ok(looked);
    }
    // A read says only the code of a secret with no value: this names its variable.
    let unset = crate::commands::needed::unset_of(&json!({ "secrets": secrets }))
        .map(|failure| failure.to_string().trim_end().to_owned());
    let scratch = Scratch::new(id, yaml.as_bytes()).map_err(unstaged)?;
    scratch
        .write_pipeline(&config, &secrets, &names)
        .map_err(unstaged)?;
    for name in names.iter().take(MAX_PROBED_STREAMS) {
        // With one stream the steps need not say which they are about.
        if !report && names.len() > 1 && view::for_steps() && log::enabled("INFO") {
            eprintln!("{}", view::step_line("Stream", name, ""));
        }
        let documented = api.documented.get(name).copied();
        looked
            .streams
            .push(read(&scratch, name, documented, unset.as_deref(), report).map_err(unstaged)?);
    }
    if !report && !looked.others.is_empty() {
        eprintln!(
            "Looked at the first {MAX_PROBED_STREAMS} streams; not read: {}",
            looked.others.join(", ")
        );
    }
    looked.yaml = scratch
        .text()
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .ok_or_else(|| unstaged("the draft could not be read".to_owned()))?;
    Ok(looked)
}

/// Read one stream of the draft and write into it what was found. `Err` is a failure of the
/// scratch folder; what the API did not give is in the answer.
fn read(
    scratch: &Scratch,
    name: &str,
    documented: Option<bool>,
    unset: Option<&str>,
    report: bool,
) -> Result<Found, String> {
    // `--quiet` leaves out the steps, never what failed.
    let steps = !report && log::enabled("INFO");
    // A step that starts, and the line that says where the records are. A person at a terminal
    // reads finished steps only.
    let step = |line: &str| {
        if steps && !view::for_steps() {
            eprintln!("{line}");
        }
    };
    let failed = |problems: &mut Vec<String>, line: String| {
        if !report {
            eprintln!("{line}");
        }
        problems.push(line);
    };
    let mut found = Found {
        name: name.to_owned(),
        ..Found::default()
    };
    // Why a page was not read, as the step and the report say it.
    let not_read = |why: String| {
        let why = match (unset, clyote_core::diagnostic_registry::lookup(&why)) {
            (Some(said), _) if why == "CLY-EXECUTION-SECRET" => said.to_owned(),
            (_, Some(entry)) => format!("{why}: {}", entry.summary),
            (_, None) => why,
        };
        format!("Stream {name} was not read: {why}")
    };
    step(&format!("Reading one page of stream {name}"));
    let page = match probe::read_page(&scratch.pipeline, name) {
        Ok(page) => Some(page),
        Err(unread) if unread.web_page && probe::reads_json(scratch, name)? => {
            probe::set_text_page(scratch, name)?;
            found.web_page = true;
            if steps && view::for_steps() {
                let value = "an HTML page, not JSON";
                eprintln!(
                    "{}",
                    view::step_line("Response", value, "(read with decoder: text)")
                );
            }
            step(&format!(
                "The response of stream {name} is an HTML page, not JSON: it is read with `decoder: text`, one record with the column `text`."
            ));
            // Read again as a run reads it: a page that is no text of its charset, or too large,
            // is said here. Nothing else is looked for in a page.
            if let Err(Unread { why, .. }) = probe::read_page(&scratch.pipeline, name) {
                failed(&mut found.problems, not_read(why));
            }
            None
        }
        Err(Unread { why, .. }) => {
            failed(&mut found.problems, not_read(why));
            None
        }
    };
    if let Some(page) = &page {
        let draft = scratch.document()?;
        let declared = probe::declared_stream(&draft, name);
        if declared.is_some_and(|declared| declared.get("records_path").is_none()) {
            match records_field(&page.body) {
                Ok(Some(field)) => {
                    if steps && view::for_steps() {
                        let value = format!("under {field}");
                        eprintln!("{}", view::step_line("Records", &value, ""));
                    }
                    step(&format!("The records are under `{field}`"));
                    probe::set_records_path(scratch, name, &field)?;
                }
                Ok(None) => {}
                Err(fields) => {
                    // A schema of the whole response would be a wrong one.
                    let message = format!(
                        "The response of stream {name} holds several lists ({}), so its records path, pagination and schema were not written.",
                        fields.join(", ")
                    );
                    let line = Problem::new("CLY-VALUE-REQUIRED", "manifest", "", message).text();
                    failed(&mut found.problems, line);
                    found.lists = fields;
                }
            }
        } else if let Some(list) = documented
            && let Some(declared) = declared
            && (page.body.is_object() || page.body.is_array())
        {
            let said: Vec<String> = declared["records_path"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|key| key.as_str().map(str::to_owned))
                .collect();
            let place = |path: &[String]| {
                if path.is_empty() {
                    "at the top of the response".to_owned()
                } else {
                    format!("under `{}`", path.join("."))
                }
            };
            match against_document(&said, list, &page.body) {
                Shown::AsDocumented => {}
                Shown::Under(path) => {
                    probe::set_records_path(scratch, name, &path.join("."))?;
                    if !report {
                        eprintln!(
                            "The document puts the records of stream {name} {}, and the page has them {}: records_path follows the page.",
                            place(&said),
                            place(&path)
                        );
                    }
                    found.in_document = Some(said);
                }
                Shown::Several(fields) => {
                    let message = format!(
                        "The response of stream {name} has no list {}, where the document puts it, and holds several ({}), so its pagination was not looked for.",
                        place(&said),
                        fields.join(", ")
                    );
                    let line = Problem::new("CLY-VALUE-REQUIRED", "manifest", "", message).text();
                    failed(&mut found.problems, line);
                    found.lists = fields;
                }
                Shown::Nowhere => failed(
                    &mut found.problems,
                    format!(
                        "The response of stream {name} shows no list {}, where the document puts it; records_path was kept as the document says.",
                        place(&said)
                    ),
                ),
            }
        }
        if found.lists.is_empty() {
            probe::complete_stream(scratch, name, !steps, &mut |told| match told {
                Told::Step(line) => step(&line),
                Told::NoPagination(why) => failed(
                    &mut found.problems,
                    format!("The pagination of stream {name} was not found: {why}"),
                ),
                Told::NoSchema(why) => failed(
                    &mut found.problems,
                    format!("The schema of stream {name} was not inferred: {why}"),
                ),
            })?;
        }
    }
    let manifest = scratch.document()?;
    if let Some(declared) = probe::declared_stream(&manifest, name) {
        found.records_path = declared["records_path"].clone();
        found.pagination = declared["pagination"]["type"].clone();
        found.schema = declared["schema"]["properties"]
            .as_object()
            .map_or(Value::Null, |properties| json!(properties.len()));
        if let Some(page) = &page
            && found.problems.is_empty()
            && found.pagination.is_null()
        {
            let (records, items) = records_of(declared, &page.body);
            found.more_pages = clyote_core::more_pages::signs(&page.body, &records)
                .evidence(items)
                .is_some();
        }
    }
    Ok(found)
}

impl Looked {
    /// For each stream looked at, what was found, as `--json` says it.
    pub(crate) fn report(&self) -> Value {
        self.streams
            .iter()
            .map(|found| {
                let mut entry = json!({
                    "stream": found.name,
                    "records_path": found.records_path,
                    "pagination": found.pagination,
                    "schema": found.schema,
                    "problems": found.problems,
                });
                if found.web_page {
                    entry["decoder"] = json!("text");
                }
                if let Some(said) = &found.in_document {
                    entry["records_path_in_document"] = json!(said);
                }
                entry
            })
            .collect()
    }

    /// Make the pagination gap of an OpenAPI draft, in the list and in its comment, say what the
    /// reading found: it goes when every stream pages, and names the others when only some do.
    pub(crate) fn settle_pagination(&mut self, gaps: &mut Vec<String>) {
        let unpaged: Vec<&str> = self
            .streams
            .iter()
            .filter(|found| found.pagination.is_null() && !found.web_page)
            .map(|found| found.name.as_str())
            .chain(self.others.iter().map(String::as_str))
            .collect();
        if unpaged.len() == self.streams.len() + self.others.len() {
            return;
        }
        let Some(at) = gaps.iter().position(|gap| gap.starts_with("pagination: ")) else {
            return;
        };
        let now = (!unpaged.is_empty()).then(|| {
            format!(
                "pagination: found for some streams only; add a paginator to these if they answer in pages: {}",
                unpaged.join(", ")
            )
        });
        let comment = |gap: &str| format!("# GAP: {gap}\n");
        let written = now.as_deref().map(comment).unwrap_or_default();
        self.yaml = self.yaml.replacen(&comment(&gaps[at]), &written, 1);
        match now {
            Some(now) => gaps[at] = now,
            None => {
                gaps.remove(at);
            }
        }
    }

    /// What is still to do, one sentence each; none for a manifest that was read whole.
    fn to_do(&self, name: &str, dir: &str) -> Vec<String> {
        // `detect pagination` and `detect schema` with what finishes the manifest.
        let commands = |given: &str| {
            format!(
                "`{CLI} detect pagination source {name}{dir}{given}` and `{CLI} detect schema source {name}{dir}{given}`"
            )
        };
        let mut left = Vec::new();
        if self.no_server {
            left.push("The document gives no https server, so the API was not read: run this again with `--url URL --force`.".to_owned());
        }
        if !self.lacking.is_empty() {
            let mut given = self.given.clone();
            for value in &self.lacking {
                let (flag, text) = if value.secret {
                    ("--source-secret", "env:VARIABLE")
                } else {
                    ("--source-value", "VALUE")
                };
                given.push_str(&format!(" {flag} {}={text}", value.name));
            }
            let names: Vec<&str> = self.lacking.iter().map(|value| &*value.name).collect();
            left.push(format!(
                "The API was not read, for want of {}: finish it with {}.",
                names.join(", "),
                commands(&given)
            ));
        }
        let lists: Vec<String> = self
            .streams
            .iter()
            .filter(|found| !found.lists.is_empty())
            .map(|found| format!("--records-path {}=FIELD", found.name))
            .collect();
        if !lists.is_empty() {
            left.push(format!(
                "Say which list holds the records: run this again with `{} --force`.",
                lists.join(" ")
            ));
        }
        for found in self.streams.iter().filter(|found| found.more_pages) {
            left.push(format!(
                "The response of stream {} shows more pages: add its pagination by hand.",
                found.name
            ));
        }
        let unfinished = self
            .streams
            .iter()
            .any(|found| found.lists.is_empty() && !found.problems.is_empty());
        if unfinished || self.lacking.is_empty() && !self.no_server && !self.others.is_empty() {
            left.push(format!("Finish it with {}.", commands(&self.given)));
        }
        left
    }

    /// What `create source` ends with: [`Looked::last_line`], or for a person at a terminal the
    /// file written and the command to run next.
    pub(crate) fn closing(&self, target: &Path, id: &str, force: bool, plan: bool) -> String {
        let line = self.last_line(target, id, force, plan);
        if !view::for_steps() || plan {
            return line;
        }
        let shown = clyote_core::home::shown(target);
        let bundle = super::import::bundle_words(target, id);
        // In a command a person copies the path is whole: `~` does not open inside quotes.
        let file = quote(&target.display().to_string());
        let (name, dir) = bundle
            .as_ref()
            .map_or((file.as_str(), ""), |dir| (id, dir.as_str()));
        let left = self.to_do(name, dir);
        if !left.is_empty() {
            let wrote = view::step_line("Wrote", &shown, "(a draft)");
            return format!("{wrote}\n\n  To finish it:\n  - {}", left.join("\n  - "));
        }
        let copy = match bundle {
            Some(_) => String::new(),
            None => format!("copy it to manifests/{id}/manifest.yaml of a project, then run "),
        };
        let next = view::next_block(&format!(
            "{copy}{CLI} create pipeline {id} --source {id}{dir}{}",
            self.given
        ));
        let unpaged: Vec<&str> = self
            .streams
            .iter()
            .filter(|found| found.pagination.is_null() && !found.web_page)
            .map(|found| &*found.name)
            .collect();
        let wrote = view::step_line("Wrote", &shown, "");
        if unpaged.is_empty() {
            return format!("{wrote}\n{next}");
        }
        let none = view::skipped_line("Pagination", "none found", &unpaged.join(", "));
        format!("{none}\n{wrote}\n{next}")
    }

    /// The last line of `create source`. It calls the manifest a draft while something is left.
    pub(crate) fn last_line(&self, target: &Path, id: &str, force: bool, plan: bool) -> String {
        let bundle = super::import::bundle_words(target, id);
        let file = quote(&target.display().to_string());
        let (name, dir) = bundle
            .as_ref()
            .map_or((file.as_str(), ""), |dir| (id, dir.as_str()));
        let left = self.to_do(name, dir);
        if plan {
            let planned = super::create::planned(target, force);
            if left.is_empty() {
                return planned;
            }
            return format!("{planned} It would be a draft. {}", left.join(" "));
        }
        let shown = clyote_core::home::shown(target);
        if !left.is_empty() {
            return format!("Wrote {shown} as a draft. {}", left.join(" "));
        }
        let copy = if bundle.is_some() {
            String::new()
        } else {
            format!("copy it to manifests/{id}/manifest.yaml of a project, then ")
        };
        let mut line = format!(
            "Wrote {shown}. Next: {copy}run `{CLI} create pipeline {id} --source {id}{dir}{}`.",
            self.given
        );
        let unpaged: Vec<&str> = self
            .streams
            .iter()
            .filter(|found| found.pagination.is_null() && !found.web_page)
            .map(|found| &*found.name)
            .collect();
        if !unpaged.is_empty() {
            line.push_str(&format!(
                " No pagination was found for: {}.",
                unpaged.join(", ")
            ));
        }
        line
    }
}
