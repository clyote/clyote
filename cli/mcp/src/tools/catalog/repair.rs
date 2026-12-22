//! The `repair` and `list_repairs` tools of the catalog. A repair is proven on `gcs`, `local`, `s3`,
//! `azure_blob`, `duckdb`, `postgres`, `mysql` and `mssql` and experimental on `snowflake` and
//! `redshift`: see `docs/reference/repair.md`.
use super::*;

/// The class of a table repair that can delete or replace committed rows: it needs the typed
/// confirmation and counts against the destructive-call budget.
pub(crate) const REPAIR_REPLACE: Class = Class::Deletes {
    effect: "repair_replace",
    scope: Some("stream"),
};

/// Whether the `dedup` argument of `repair` replaces rows (`replace`, `when_changed`, or none
/// at all, which an `append_deduped` stream takes and merges by its own rule).
pub(crate) fn replaces_rows(arguments: &Map<String, Value>) -> bool {
    matches!(
        arguments.get("dedup").and_then(Value::as_str),
        None | Some("replace" | "when_changed")
    )
}

pub(super) const REPAIR: Tool = Tool {
    name: "repair",
    title: "",
    description: "`clyote repair`: extract a past period of one stream again, behind the live cursor, and commit it window by window with its own state; the live cursor never moves. This writes: ask the person first, then give `confirm`. With `plan`, resolve the range, windows, deduplication and counts, write nothing and return the `run_arguments`. With `abandon`, end one repair. See `docs/reference/repair.md`.",
    class: Class::Writes("writes_destination"),
    network: true,
    companion: None,
    one_of: &[],
    properties: &[
        required("pipeline", Kind::Pipeline(Use::Write), PIPELINE),
        optional(
            "stream",
            Kind::Text,
            "The stream: its name, or `namespace/name`. Required without `abandon`.",
        ),
        optional(
            "from",
            Kind::Text,
            "First instant of the range, included. Required without `plan`; with it, default the stream's start date.",
        ),
        optional(
            "to",
            Kind::Text,
            "Instant the range ends before, excluded. Required without `plan`; with it, default the live cursor.",
        ),
        optional(
            "step",
            Kind::Text,
            "Length of one window, an ISO 8601 duration. Required without `plan`; with it, default the manifest's step, else `P1D`.",
        ),
        optional(
            "dedup",
            Kind::Choice(&["replace", "skip_existing", "when_changed"]),
            "Which rows of a window are written. Default `skip_existing` with a primary key, else `replace`. Leave it out for an append_deduped stream: its own rule decides.",
        ),
        optional(
            "allow_before_start_date",
            Kind::Boolean,
            "Allow a range that starts before the stream's start date.",
        ),
        optional(
            "client_side_range",
            Kind::Boolean,
            "For an API that takes no window start or end: read each partition to the present in one window and keep only the rows of the range.",
        ),
        optional(
            "plan",
            Kind::Boolean,
            "Say what would happen, and write nothing.",
        ),
        optional(
            "count",
            Kind::Choice(&["metadata", "data", "source"]),
            "With `plan`: where the counts per day come from. Default `metadata`.",
        ),
        optional(
            "low_ratio",
            Kind::Text,
            "With `plan`: a day is `low` under this fraction of the median day. Default 0.5.",
        ),
        optional(
            "max_runs",
            Kind::Integer { min: 1, max: 1000 },
            "Runs in all, up to 1000, while each succeeds and windows remain. Default 1.",
        ),
        optional(
            "abandon",
            Kind::Text,
            "The ID of a repair to end, as `list_repairs` returns it.",
        ),
        optional(
            "confirm",
            Kind::Confirm,
            "Required to write: `<pipeline id>:repair_replace:<stream>`; with dedup skip_existing `<pipeline id>:repair:<stream>`; with `abandon` `<pipeline id>:repair_abandon`.",
        ),
    ],
    call: repair,
};

pub(super) const LIST_REPAIRS: Tool = command_tool!(
    "list_repairs",
    "`clyote list repairs`: the open and complete repairs of a pipeline. Writes nothing and reads no source.",
    Class::Read,
    true,
    None,
    ["list", "repairs"],
    [DESTINATION_PIPELINE],
    ["pipeline"],
    ["--json"]
);
