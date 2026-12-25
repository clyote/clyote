//! `clyote ops clean --cache`, run here: the field entries of the analysis kind that no pipeline references any more.
//!
//! A field's entry is the archive of a paid answer, so a removed field keeps its entries: nothing is
//! deleted by a run. The prune is plan-first. It reads the pipelines given, computes the digest of
//! every analysis field they name, lists the entries of the destination's result cache and reports
//! the entries whose digest none of them names. Only with `--delete` does it remove the unreferenced
//! entries stored before the retention (`--retention-days`, 30 by default).
//!
//! The destination is that of the first pipeline's enrich stages. Stages may keep their results in
//! several stores, a `destination` or `output.prefix` of their own: each is listed, and the plan
//! adds them up.
//!
//! The cache is shared by every pipeline of a destination, and by every one whose `control` block
//! names the same place, and an entry of a pipeline nobody named looks unreferenced. So the prune
//! first looks at the project's other pipelines and refuses when one of them has an enrich stage
//! on the same destination or the same control place, or cannot be read. Without `--delete`
//! nothing is created or written.
//!
//! With a `control` block, the entries in the place it names and those
//! beside the data are both listed and removed.

use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::{PIPELINES, Places};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use chrono::Utc;
use clyote_core::ValidatedConfiguration;
use clyote_core::destinations::{DestinationStore, declared_place};
use clyote_core::transform::{Tool, pipeline_document, stages};
use clyote_enrich::{CachedResult, OperationKind, PruneEntry};
use clyote_runtime::result::{Console, Process};
use serde_json::{Value, json};

use crate::documents::load_documents_offline;
use crate::notice::{self, Stop};
use crate::store::{ProcessStores, ResultStore};
use crate::validate::{self, ValidateArgs};

/// The cache scope of the field entries, under the destination's cache (see `store.rs`).
const FIELD_CACHE: &str = "enrich/shared/cache/analysis-field/";
/// The retention when `--retention-days` is not given.
const DEFAULT_RETENTION_DAYS: u32 = 30;
/// What a prune does to the entries of a pipeline it was not given.
const OTHERS_GO: &str = "Entries of any other pipeline of this destination count as unreferenced: \
                         a deletion removes them, and they would be paid for again.";

#[derive(clap::Subcommand)]
pub enum CacheCommand {
    /// List the analysis field entries that no pipeline references, and with `--delete`, remove the
    /// unreferenced ones stored before the retention. Nothing is deleted without the flag.
    Prune(PruneArgs),
}

#[derive(clap::Args, Clone, Default)]
pub struct PruneArgs {
    /// A pipeline whose analysis fields keep their entries. Repeat it for each pipeline.
    #[arg(long = "pipeline", value_name = "PATH", required = true)]
    pub pipelines: Vec<PathBuf>,
    /// Remove the unreferenced entries stored before the retention.
    #[arg(long)]
    pub delete: bool,
    /// An unreferenced entry is removed only when it was stored more than this many days ago.
    #[arg(long, default_value_t = DEFAULT_RETENTION_DAYS)]
    pub retention_days: u32,
    /// Print the plan as JSON.
    #[arg(long)]
    pub json: bool,
    /// Only check that no other pipeline of the project shares the destination; print nothing
    /// when none does. `clyote ops clean` asks it before it asks the person.
    #[arg(long, hide = true)]
    pub check: bool,
}

/// The process entry of `clyote enrich cache`.
pub fn cache(command: &CacheCommand) -> ExitCode {
    match command {
        CacheCommand::Prune(args) => ExitCode::from(prune(args, &mut Process)),
    }
}

/// The digests of every analysis field the pipelines name, and, of the enrich stages of the first
/// pipeline, one loaded for each store they keep their results in.
fn live_digests(args: &PruneArgs) -> Result<(BTreeSet<String>, Vec<validate::Valid>), String> {
    let mut live = BTreeSet::new();
    let mut stores: Vec<validate::Valid> = Vec::new();
    for (index, pipeline) in args.pipelines.iter().enumerate() {
        let ids = clyote_runtime::load::stage_ids(Some(pipeline), Tool::Enrich);
        // Without a stage the check says that there is none.
        let wanted: Vec<Option<String>> = if ids.is_empty() {
            vec![None]
        } else {
            ids.into_iter().map(Some).collect()
        };
        for stage in wanted {
            let valid = validate::check(&ValidateArgs {
                pipeline: Some(pipeline.clone()),
                stage,
                json: false,
            })
            .map_err(|failure| {
                format!(
                    "the pipeline {} is not valid:\n{}",
                    pipeline.display(),
                    failure.stderr_text().trim_end()
                )
            })?;
            for output in &valid.block.outputs {
                for operation in &output.operations {
                    if matches!(operation.kind, OperationKind::Analysis(_)) {
                        let units = clyote_enrich::analysis_units(&valid.block.model, operation)
                            .map_err(|path| format!("the instruction file {path} is not read"))?;
                        live.extend(units.into_iter().map(|unit| unit.digest));
                    }
                }
            }
            if index == 0
                && !stores
                    .iter()
                    .any(|held| shelf(&held.loaded) == shelf(&valid.loaded))
            {
                stores.push(valid);
            }
        }
    }
    if stores.is_empty() {
        return Err("no pipeline given".to_owned());
    }
    Ok((live, stores))
}

/// Where a stage keeps its paid results.
#[derive(PartialEq)]
struct Shelf {
    /// Beside its data: the destination's type, its bucket or directory, and the prefix.
    data: (String, String, String),
    /// The place its `control` block names, when there is one.
    control: Option<String>,
}

impl Shelf {
    /// Whether the two stages may have entries in one place.
    fn shares(&self, other: &Self) -> bool {
        self.data == other.data || (self.control.is_some() && self.control == other.control)
    }
}

fn shelf(loaded: &ValidatedConfiguration) -> Shelf {
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    let path = Path::new(&bucket);
    // A directory is the same one however its path is written.
    let bucket = if path.is_absolute() {
        path.canonicalize()
            .or_else(|_| std::path::absolute(path))
            .map_or(bucket.clone(), |path| path.display().to_string())
    } else {
        bucket
    };
    Shelf {
        data: (
            loaded.destination_type.clone(),
            bucket,
            prefix.trim_matches('/').to_owned(),
        ),
        control: declared_place(&loaded.destination_type, &loaded.destination_bytes)
            .map(|place| place.place().to_string()),
    }
}

fn same_file(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

/// The other Pipeline files that may share a destination with a named one, each with the word
/// `--keep` takes for it: those Clyote knows by name, and those of the `pipelines` folder that
/// holds a named one.
fn other_pipelines(places: &Places, named: &[PathBuf]) -> Vec<(PathBuf, String)> {
    let mut found = BTreeMap::new();
    for (name, path) in places.pipelines() {
        found.insert(same_file(&path), name);
    }
    for path in named {
        let Some(folder) = std::path::absolute(path).ok().and_then(|path| {
            path.ancestors()
                .skip(1)
                .find(|directory| directory.file_name().is_some_and(|name| name == PIPELINES))
                .map(Path::to_path_buf)
        }) else {
            continue;
        };
        let Ok(entries) = std::fs::read_dir(folder) else {
            continue;
        };
        for entry in entries.filter_map(Result::ok).map(|entry| entry.path()) {
            let file = if entry.is_dir() {
                entry.join("pipeline.yaml")
            } else {
                entry
            };
            let is_document = file
                .extension()
                .is_some_and(|extension| ["yaml", "yml", "json"].iter().any(|k| extension == *k));
            if is_document && file.is_file() {
                let shown = file.display().to_string();
                found.entry(same_file(&file)).or_insert(shown);
            }
        }
    }
    for path in named {
        found.remove(&same_file(path));
    }
    found.into_iter().collect()
}

/// Why the prune must not run, when a pipeline it was not given may have entries in `shelves`.
fn unnamed_sharers(others: &[(PathBuf, String)], shelves: &[Shelf]) -> Result<(), String> {
    let mut sharing = Vec::new();
    let mut unreadable = Vec::new();
    for (path, word) in others {
        let Some(document) = std::fs::read(path)
            .ok()
            .and_then(|bytes| pipeline_document(&bytes))
        else {
            unreadable.push(path.display().to_string());
            continue;
        };
        for stage in stages(&document, Tool::Enrich) {
            match load_documents_offline(Some(path), Some(stage.id)) {
                Ok(loaded) if shelves.iter().any(|held| held.shares(&shelf(&loaded))) => {
                    sharing.push(word.clone());
                    break;
                }
                Ok(_) => {}
                Err(_) => {
                    unreadable.push(path.display().to_string());
                    break;
                }
            }
        }
    }
    let mut reasons = Vec::new();
    if !sharing.is_empty() {
        let keep: Vec<String> = sharing
            .iter()
            .map(|word| format!("--keep {word}"))
            .collect();
        reasons.push(format!(
            "these pipelines have an enrich stage on the same destination or control place and \
             are not named, so their cache entries would count as unreferenced: {}. Add {}.",
            sharing.join(", "),
            keep.join(" ")
        ));
    }
    if !unreadable.is_empty() {
        reasons.push(format!(
            "these pipelines cannot be read, so they may use the same cache: {}. Fix or move them \
             first.",
            unreadable.join(", ")
        ));
    }
    if reasons.is_empty() {
        Ok(())
    } else {
        Err(reasons.join(" "))
    }
}

/// The name a pipeline file goes by: its folder's for `<name>/pipeline.yaml`, else its stem.
fn name_of(path: &Path) -> String {
    let stem = path.file_stem().and_then(|stem| stem.to_str());
    let folder = path
        .parent()
        .and_then(Path::file_name)
        .and_then(|name| name.to_str());
    match (stem, folder) {
        (Some("pipeline"), Some(folder)) => folder.to_owned(),
        (Some(stem), _) => stem.to_owned(),
        _ => path.display().to_string(),
    }
}

/// What a prune found and did, added up over the stores.
#[derive(Default)]
struct Pruned {
    entries: usize,
    unreferenced: u64,
    unreferenced_bytes: u64,
    deletable: usize,
    deleted: u64,
}

/// The data of the pipeline is of this build's output contract. A store that cannot be opened is
/// left to the prune, which opens it next and says so.
fn current_contract(loaded: &ValidatedConfiguration) -> Result<(), &'static str> {
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    let Ok(Some(mut store)) = ProcessStores::open_existing(loaded, &bucket, &prefix) else {
        return Ok(());
    };
    let timeout = std::time::Duration::from_secs(30);
    clyote_core::commit::check_current_contract(&mut store, &loaded.pipeline_id, timeout)
        .map_err(|failure| failure.safe_code())
}

/// Opens the store of `loaded` and prunes its field entries, adding what it found to `total`.
/// `Err` names the step that failed.
fn prune_store(
    args: &PruneArgs,
    loaded: &ValidatedConfiguration,
    live: &BTreeSet<String>,
    total: &mut Pruned,
) -> Result<(), &'static str> {
    let (bucket, prefix) = loaded
        .plan
        .destination()
        .map(|destination| (destination.bucket.clone(), destination.prefix.clone()))
        .unwrap_or_default();
    // A plan opens what is there and creates nothing: a destination with no store has no entries.
    let opened = if args.delete {
        ProcessStores::open(loaded, &bucket, &prefix).map(Some)
    } else {
        ProcessStores::open_existing(loaded, &bucket, &prefix)
    };
    let store = opened
        .map_err(|_| "destination")?
        .map(|store| ResultStore::of_stage(store, loaded, &prefix));
    if let Some(store) = &store {
        // One page at a time: neither the listing nor the entries of a large cache are held whole.
        for page in store.cache_pages(FIELD_CACHE) {
            prune_page(args, loaded, store, &page, live, total)?;
        }
    }
    Ok(())
}

/// Lists the field entries whose path starts with `page`, removes the deletable ones when `args`
/// asks, and adds what it found to `total`.
fn prune_page(
    args: &PruneArgs,
    loaded: &ValidatedConfiguration,
    store: &ResultStore<DestinationStore>,
    page: &str,
    live: &BTreeSet<String>,
    total: &mut Pruned,
) -> Result<(), &'static str> {
    let paths = store.list_objects(page).map_err(|_| "list_cache")?;
    let mut entries = Vec::with_capacity(paths.len());
    for path in &paths {
        let Ok(Some(text)) = store.read_object(path) else {
            continue;
        };
        let Some(result) = serde_json::from_str::<Value>(&text)
            .ok()
            .and_then(|value| CachedResult::from_json(&value))
        else {
            continue;
        };
        let Some(digest) = result.output.get("digest").and_then(Value::as_str) else {
            continue;
        };
        let stored_at = result
            .output
            .get("stored_at")
            .and_then(Value::as_str)
            .unwrap_or_default();
        entries.push(PruneEntry {
            key: path.clone(),
            digest: digest.to_owned(),
            stored_at: stored_at.to_owned(),
            bytes: text.len() as u64,
        });
    }
    let plan = clyote_enrich::prune_plan(&entries, live, Utc::now(), args.retention_days);
    if args.delete && !plan.deletable.is_empty() {
        store
            .confirm_place(&loaded.pipeline_id)
            .map_err(|_| "control_location")?;
        for path in &plan.deletable {
            match store.delete_object(path) {
                Ok(true) => total.deleted += 1,
                Ok(false) => {}
                Err(_) => return Err("delete_cache"),
            }
        }
    }
    total.entries += entries.len();
    total.unreferenced += plan.unreferenced;
    total.unreferenced_bytes += plan.unreferenced_bytes;
    total.deletable += plan.deletable.len();
    Ok(())
}

/// Runs the prune and returns its exit code: 0 with a plan (or a deletion), 2 when it cannot run.
pub fn prune(args: &PruneArgs, console: &mut dyn Console) -> u8 {
    // Which other pipelines use the cache decides what may go: a config location that cannot be
    // read stops the command.
    if clyote_runtime::pipeline_arg::require_config(args.json).is_err() {
        return EXIT_NOT_STARTED;
    }
    prune_in(args, &Places::of_process(), console)
}

/// Says why the pipelines given cannot be pruned for.
fn not_started(console: &mut dyn Console, message: &str) -> u8 {
    console.err(&format!("error: {message}"));
    notice::stopped(Stop::NOT_STARTED, None, Some("pipeline"));
    EXIT_NOT_STARTED
}

fn prune_in(args: &PruneArgs, places: &Places, console: &mut dyn Console) -> u8 {
    let (live, stores) = match live_digests(args) {
        Ok(found) => found,
        Err(message) => return not_started(console, &message),
    };
    let Some(loaded) = stores.first().map(|valid| &valid.loaded) else {
        return not_started(console, "no pipeline given");
    };
    notice::begin(&loaded.pipeline_id, None);
    let mut others = other_pipelines(places, &args.pipelines);
    // With a config location, the pipelines of the folder one is in may use the cache too.
    if clyote_runtime::config_location::is_set() {
        others.extend(other_pipelines(&Places::local(), &args.pipelines));
    }
    let shelves: Vec<Shelf> = stores.iter().map(|valid| shelf(&valid.loaded)).collect();
    if let Err(message) = unnamed_sharers(&others, &shelves) {
        if args.json {
            console.err(&json!({"error": "refused", "message": message}).to_string());
        } else {
            console.err(&format!("error: {message}"));
        }
        notice::stopped(Stop::NOT_STARTED, None, Some("shared_cache"));
        return EXIT_NOT_STARTED;
    }
    // Before the entries are judged: a newer version may name them by rules this build lacks.
    for valid in &stores {
        if let Err(code) = current_contract(&valid.loaded) {
            let message = format!(
                "error: the cache of {} is not judged: {code}",
                valid.loaded.pipeline_id
            );
            if args.json {
                let refused = json!({"error": "refused", "code": code, "message": message});
                console.err(&refused.to_string());
            } else {
                console.err(&clyote_runtime::view::failure_lines(code, message));
            }
            notice::stopped(Stop::NOT_STARTED, Some(code), Some("contract"));
            return EXIT_NOT_STARTED;
        }
    }
    if args.check {
        return EXIT_SUCCESS;
    }
    let mut total = Pruned::default();
    for valid in &stores {
        if let Err(step) = prune_store(args, &valid.loaded, &live, &mut total) {
            notice::stopped(Stop::NOT_STARTED, None, Some(step));
            return EXIT_NOT_STARTED;
        }
    }
    let Pruned {
        entries,
        unreferenced,
        unreferenced_bytes,
        deletable,
        deleted,
    } = total;
    let summary = json!({
        "pipeline": loaded.pipeline_id,
        "entries": entries,
        "live_digests": live.len(),
        "unreferenced": unreferenced,
        "unreferenced_bytes": unreferenced_bytes,
        "retention_days": args.retention_days,
        "deletable": deletable,
        "deleted": deleted,
        "deleting": args.delete,
        "kept_pipelines": args.pipelines.iter().map(|path| name_of(path)).collect::<Vec<_>>(),
        "note": OTHERS_GO,
    });
    if args.json {
        console.out(&summary.to_string());
    } else {
        console.out(&format!(
            "Cache of {}: {} field entries, {} unreferenced ({} bytes), {} stored more than {} days \
             ago{}.",
            loaded.pipeline_id,
            entries,
            unreferenced,
            unreferenced_bytes,
            deletable,
            args.retention_days,
            if args.delete {
                format!(", {deleted} deleted")
            } else {
                ", none removed".to_owned()
            }
        ));
        let kept: Vec<String> = args.pipelines.iter().map(|path| name_of(path)).collect();
        console.out(&format!(
            "Entries stay only for: {}. {OTHERS_GO}",
            kept.join(", ")
        ));
    }
    EXIT_SUCCESS
}

#[cfg(test)]
#[path = "../tests/unit/cache_prune/tests.rs"]
mod tests;
