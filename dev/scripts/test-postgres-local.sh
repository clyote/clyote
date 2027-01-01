#!/usr/bin/env bash
# Counted correctness checks against an explicitly disposable loopback fixture.
# --external never provisions or calls Docker; no args provisions only on hosted Linux.
# --local-podman starts one disposable postgres:17 in rootless Podman for this run only, with a
# 512 MiB memory limit, published on a free loopback port, a password generated for the run and
# passed through the environment (never on a command line or in a file), and runs the destination
# and end-to-end tests. The source tests keep their fixed credentials and do not run in this mode.
set -euo pipefail
cd "$(dirname "$0")/../.."
source dev/scripts/ci-environment.sh
mode=${1:---hosted-container}
[[ $# -le 1 ]] || { echo 'usage: dev/scripts/test-postgres-local.sh [--external|--hosted-container|--local-podman]' >&2; exit 64; }
container_name=
container_tool=docker
test_log=
cleanup() {
  [[ -z $container_name ]] || ${container_tool:-docker} rm --force "$container_name" >/dev/null 2>&1 || true
  [[ -z $test_log ]] || rm -f "$test_log"
}
case "$mode" in
  --external)
    [[ ${CLYOTE_TEST_POSTGRES_DISPOSABLE:-} == 1 ]] || { echo '--external requires CLYOTE_TEST_POSTGRES_DISPOSABLE=1 for a disposable loopback fixture' >&2; exit 64; }
    port=${CLYOTE_TEST_POSTGRES_PORT:-}
    if ! [[ $port =~ ^[1-9][0-9]{0,4}$ ]] || ((port > 65535)); then
      echo '--external requires CLYOTE_TEST_POSTGRES_PORT in 1..65535' >&2
      exit 64
    fi
    ;;
  --hosted-container)
    clyote_require_hosted_linux
    ;;
  --local-podman)
    command -v podman >/dev/null || { echo '--local-podman needs podman' >&2; exit 69; }
    container_tool=podman
    ;;
  *) echo 'usage: dev/scripts/test-postgres-local.sh [--external|--hosted-container|--local-podman]' >&2; exit 64 ;;
esac
ci_bin=$(dev/scripts/clyote-ci.sh --print-path)
test_log=$(mktemp)
trap cleanup EXIT
if [[ $mode == --local-podman ]]; then
  container_name="clyote-postgres-test-${RANDOM}-${RANDOM}"
  # The password lives in this process's environment only; the container reads it by name.
  CLYOTE_TEST_POSTGRES_PASSWORD=$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 24)
  export CLYOTE_TEST_POSTGRES_PASSWORD POSTGRES_PASSWORD=$CLYOTE_TEST_POSTGRES_PASSWORD
  podman run --detach --rm --name "$container_name" --memory 512m \
    --env POSTGRES_DB=clyote_test --env POSTGRES_USER=clyote_test --env POSTGRES_PASSWORD \
    --publish 127.0.0.1::5432 docker.io/library/postgres:17 -c max_connections=200 >/dev/null
  unset POSTGRES_PASSWORD
  port="$(podman port "$container_name" 5432/tcp | head -n 1 | sed 's/.*://')"
elif [[ $mode == --hosted-container ]]; then
  container_name="clyote-postgres-test-${RANDOM}-${RANDOM}"
  docker run --detach --rm --name "$container_name" \
    --env POSTGRES_DB=clyote_test --env POSTGRES_USER=clyote_test --env POSTGRES_PASSWORD=clyote-test \
    --publish 127.0.0.1::5432 postgres:17-alpine >/dev/null
  port="$(docker port "$container_name" 5432/tcp | sed 's/.*://')"
fi
ready=false
for _ in $(seq 1 60); do
  if [[ -z $container_name ]] || "$container_tool" exec "$container_name" pg_isready --username=clyote_test --dbname=clyote_test >/dev/null 2>&1; then
    if nc -z -w 1 127.0.0.1 "$port"; then ready=true; break; fi
  fi
  sleep 1
done
if [[ $ready != true ]]; then
  [[ -z $container_name ]] || "$container_tool" logs "$container_name" 2>&1 | sed 's/^/  /' >&2
  echo 'Disposable loopback PostgreSQL did not become ready.' >&2
  exit 1
fi
executed=0
failed=()
cargo_status=0
# check KIND TEST COMMAND...: run one ignored test and require that exactly one test ran and passed.
# A test that fails, or that does not run as exactly one passing test, is recorded and the run goes
# on, so one run shows every failure; the script fails at the end with the list.
check() {
  local kind=$1 test=$2 status=0
  shift 2
  "$@" | tee "$test_log" || status=$?
  if ((status != 0)); then
    echo "PostgreSQL gate: the $kind test $test failed (cargo exit status $status)." >&2
    failed+=("$kind: $test")
    ((cargo_status != 0)) || cargo_status=$status
  elif ! "$ci_bin" verify-harness "$test_log"; then
    echo "Disposable PostgreSQL gate must execute exactly one passing $kind test: $test." >&2
    failed+=("$kind: $test (did not run as exactly one passing test)")
  else
    executed=$((executed + 1))
  fi
}
tests=(
  tests::local_postgres_snapshot_and_incremental_resume
  tests::json_contract::local_postgres_json_values_and_rejections
  tests::json_contract::local_postgres_datetime_cursor_resumes_with_typed_bounds
  tests::json_contract::local_postgres_integer_cursor_boundaries
  tests::json_contract::local_postgres_json_row_batch_and_run_budgets
  tests::publication::local_postgres_json_committed_reads_and_retry
)
[[ $mode != --local-podman ]] || tests=()
# The bash of macOS refuses an empty list under `set -u`, and `--local-podman` leaves this one empty.
for test in ${tests[@]+"${tests[@]}"}; do
  check integration "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p clyote-postgres "$test" -- --ignored --exact --nocapture
done
# The PostgreSQL destination: its adapter tests, then the binary end to end. Each is one ignored
# test run alone, so the harness check counts exactly one passing test per run.
destination_tests=(
  the_control_table_meets_the_store_contract
  racing_compare_and_swaps_have_exactly_one_winner
  thirty_concurrent_runs_produce_a_single_commit
  two_racing_runs_have_exactly_one_committer_in_each_of_thirty_rounds
  a_connection_killed_before_commit_leaves_no_rows_no_table_and_no_cursor
  a_connection_killed_after_commit_was_sent_is_recovered_by_the_run_key
  an_unknown_outcome_is_settled_by_the_next_attempt_without_duplicate_rows
  overwrite_replaces_the_table_with_exactly_the_last_run
  append_keeps_every_row_of_every_run
  overwrite_deduped_keeps_the_latest_row_of_each_key_in_the_run
  append_deduped_updates_by_key_and_lets_a_newer_cursor_win
  deduplicating_modes_refuse_a_record_with_a_null_or_missing_key
  every_type_round_trips_with_nulls_and_undeclared_fields
  hostile_column_names_are_quoted_and_never_executed
  schema_evolution_accepts_additive_changes_and_refuses_the_rest
  an_overwrite_never_retypes_a_column_and_says_so
  a_required_column_the_schema_lacks_is_refused_and_says_so
  duplicate_keys_already_in_the_table_refuse_a_deduplicating_mode_and_say_so
  a_value_a_column_cannot_take_is_refused_with_its_reason_and_publishes_nothing
  reject_empty_overwrite_keeps_the_table_when_a_run_reads_nothing
  each_stream_has_its_own_columns_and_an_empty_one_takes_no_rows_away
  a_table_the_destination_did_not_create_is_never_written_or_dropped
  the_control_table_is_created_once_and_a_foreign_one_is_kept
  conforms_to_output_contract
  a_table_without_the_contract_columns_is_refused
  an_additive_change_is_applied_by_default_and_refused_when_the_policy_says
  a_removed_field_keeps_its_column_with_nulls_or_is_refused_by_policy
  a_widening_is_refused_by_default_and_retypes_the_column_when_allowed
  a_breaking_change_is_refused_under_every_policy_and_names_the_types
  a_run_recovered_after_a_lost_commit_answer_has_the_raw_ids_of_a_clean_run
  a_second_run_whose_writer_is_killed_leaves_the_first_run_whole_and_its_retry_adds_it_once
  a_second_run_whose_commit_answer_is_lost_is_settled_by_its_key_without_duplicates
  a_second_run_with_a_changed_schema_is_judged_against_the_first_before_anything_is_written
  a_backfill_with_more_windows_than_the_partition_limit_finishes_over_chained_runs
  a_failure_in_a_later_chained_run_keeps_the_windows_of_the_runs_before_it
  a_window_commit_moves_rows_cursor_and_pointer_together
  a_connection_killed_during_a_window_commit_keeps_the_last_one
  a_lost_lease_stops_the_next_window_commit
  a_failed_run_keeps_its_window_commits_and_says_so
  a_window_commit_whose_answer_cannot_be_read_is_unknown
  a_limit_after_a_window_commit_keeps_it_and_the_next_run_finishes
  a_window_too_large_for_the_run_is_halved_into_the_database
  a_load_killed_at_every_commit_equals_an_uninterrupted_load
  the_winner_of_each_key_follows_the_shared_parity_fixture
  a_postgres_control_location_lets_the_bucket_be_cleaned
  the_run_views_tell_the_runs_their_streams_and_the_cursor
  the_run_views_show_the_lease_and_both_attempts_of_a_retried_run
  the_run_views_keep_the_checks_that_stopped_a_run
  the_run_views_follow_the_archive_and_pass_over_a_record_they_cannot_read
  the_run_views_answer_over_fifty_thousand_runs
  a_role_without_create_still_runs_and_no_view_is_made
  a_reader_granted_the_views_cannot_read_the_control_table
  the_run_views_are_made_once_and_left_to_a_newer_release
)
for test in "${destination_tests[@]}"; do
  check destination "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p clyote-postgres --features destination --test destination_db "$test" -- --ignored --exact --nocapture
done
# The reader of `query` and `export`: what it must never do, then the binary end to end. Its unit
# tests are in the adapter, where its connection can be reached.
for test in a_reader_connection_is_refused_a_write_by_the_server only_the_table_the_pipeline_wrote_in_the_destination_is_read a_schema_no_run_wrote_is_not_read_and_nothing_is_made a_user_needs_usage_and_select_and_is_told_what_is_missing a_row_policy_gives_a_refusal_and_not_fewer_rows the_rows_of_a_table_that_inherits_are_not_read an_overwrite_between_two_pages_and_two_tables_is_not_seen a_table_rewritten_since_the_snapshot_is_refused_and_never_read_as_empty a_table_a_run_is_changing_is_given_up_and_the_run_goes_on a_connection_the_server_ends_is_not_opened_again pages_of_large_rows_hold_fewer_of_them the_statement_a_reader_waits_for_is_cancelled_from_another_thread rows_wider_than_the_ones_before_are_held_to_the_bytes_of_a_page a_page_whose_bytes_are_full_asks_the_server_for_no_more_rows a_control_record_is_given_up_when_its_time_is_over; do
  check reader "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p clyote-postgres --features destination --lib "destination::reader::tests::$test" -- --ignored --exact --nocapture
done
for test in the_binary_writes_a_loopback_source_into_postgres_twice the_binary_names_the_refusal_of_a_table_it_does_not_own the_binary_tells_a_failure_and_the_recovery_after_it_with_postgres the_binary_writes_record_as_json_and_flat_into_postgres; do
  check end-to-end "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p clyote-extract --no-default-features --features http,postgres-destination --test postgres_destination "$test" -- --ignored --exact --nocapture
done
# cli/clyote/tests/database_sources.rs: the binary reads this server as a source. `export` reads the
# result back, and over whole tables a transform stage and `query` read it too.
source_features=transform,ops,gcs,localfs,secrets,postgres
for test in postgres_reads_whole_tables postgres_reads_filtered_rows postgres_reads_by_cursor postgres_reads_by_date postgres_reads_in_parts postgres_goes_on_between_parts postgres_refuses_a_value_over_the_limit; do
  check source "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p clyote --no-default-features --features "$source_features" --test integration "database_sources::postgresql::$test" -- --ignored --exact --nocapture
done
# cli/clyote/tests/control_postgres.rs: a topic keeps its cursor, lease and receipts on this server
# through the `control` block. A loopback server stands in for the source and for Pub/Sub.
control_features=http,gcs,localfs,secrets,ops,postgres-destination,pubsub
for test in an_incremental_stream_keeps_its_cursor_in_postgres of_two_competing_runs_one_holds_the_lease a_control_connection_the_server_closed_is_opened_again a_pointer_write_whose_answer_is_lost_is_read_back a_run_killed_between_publication_and_the_pointer_is_published_again pipelines_and_a_postgres_destination_share_one_schema; do
  check control "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p clyote --no-default-features --features "$control_features" --test integration "control_postgres::$test" -- --ignored --exact --nocapture
done
# cli/clyote/tests/query_postgres.rs: a Pipeline that loads into this server, read back with `query`
# and `export` and compared with the same one that loads into a directory.
query_features=http,gcs,localfs,secrets,ops,transform,postgres-destination
for test in rows_loaded_into_postgres_are_read_as_those_of_a_local_destination a_query_over_postgres_sends_no_sql_and_says_why_it_cannot_read a_query_holds_no_table_while_it_prints a_rounded_number_is_warned_of_only_where_the_query_reads_its_column; do
  check query "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p clyote --no-default-features --features "$query_features" --test integration "query_postgres::$test" -- --ignored --exact --nocapture
done
# cli/clyote/tests/control_elsewhere.rs: a bucket Pipeline with a stage whose `control` block is
# this server. `query`, `export` and `status`, from the binary and over MCP, create nothing on it.
# A loopback server stands in for the bucket.
for test in a_command_that_reads_creates_nothing_in_a_postgres_control_place; do
  check control "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p clyote --no-default-features --features "$query_features,mcp" --test integration "control_elsewhere::$test" -- --ignored --exact --nocapture
done
# cli/mcp/tests/postgres_reads: `query`, `export` and `status` of the same kind of destination over
# MCP. The server starts the `clyote` beside it, which is the one the loop above built.
for test in query_export_and_status_read_a_postgres_destination_over_stdio; do
  check mcp "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p clyote-mcp --test integration "stdio::postgres_reads::$test" -- --ignored --exact --nocapture
done
# cli/clyote/tests/config_postgres.rs: a project published to this server with `publish config` and
# run from there.
for test in a_run_reads_one_version_while_another_is_published of_two_publishers_at_once_the_second_is_refused a_connection_lost_in_a_publication_leaves_a_whole_version_or_none a_reader_reads_without_write_access_and_a_publisher_needs_only_the_listed_rights a_certificate_nobody_signed_is_refused a_password_in_the_address_is_refused_before_anything_connects a_pipeline_written_as_one_file_is_published_and_run_by_its_name; do
  check config "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p clyote --no-default-features --features "$control_features" --test integration "config_postgres::$test" -- --ignored --exact --nocapture
done
# A Clyote Transform stage and a Clyote Enrich stage write a table of their own on PostgreSQL, and the
# token ledger of `enrich` is kept there. They read the password of the hosted fixture through
# CLYOTE_TEST_PG_PASSWORD.
export CLYOTE_TEST_PG_PASSWORD=${CLYOTE_TEST_POSTGRES_PASSWORD:-clyote-test}
for stage in \
  'clyote-transform-cli table_destinations::a_stage_writes_its_own_postgres_table_and_a_replay_adds_no_row' \
  'clyote-enrich-cli table_destinations::a_stage_enriches_into_its_own_postgres_table' \
  'clyote-enrich-cli ledger_postgres::invocations_share_one_total_in_postgres'; do
  read -r package test <<<"$stage"
  check stage "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p "$package" --features postgres-destination --test integration "$test" -- --ignored --exact --nocapture
done
# A Clyote Enrich stage keeps what it pays for and spends in this server through the `control`
# block; an in-memory double stands in for its bucket.
test=control_records::a_stage_keeps_its_records_in_postgres
check control "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 CLYOTE_TEST_POSTGRES_PORT="$port" cargo test --locked -p clyote-enrich-cli --features postgres-destination,s3 --test integration "$test" -- --ignored --exact --nocapture
# The logical-replication source tests need a second server, started with `wal_level=logical`, that
# the caller names; they run only then. The gate and the full sweep start one and require these tests
# in their logs.
if [[ -n ${CLYOTE_TEST_PG_CDC_PORT:-} ]]; then
  [[ -n ${CLYOTE_TEST_PG_CDC_PASSWORD:-} ]] || { echo 'CLYOTE_TEST_PG_CDC_PORT also needs CLYOTE_TEST_PG_CDC_PASSWORD' >&2; exit 64; }
  test=cdc::tests::live_postgres_dynamic_discover_and_logical_replication_cdc
  check replication "$test" cargo test --locked -p clyote-postgres --lib "$test" -- --ignored --exact --nocapture
  for name in postgres_captures_changes postgres_hashes_a_key_in_changes postgres_captures_values postgres_refuses_a_renamed_column_until_the_state_is_reset; do
    test=database_sources::postgresql::$name
    check replication "$test" env CLYOTE_TEST_POSTGRES_DISPOSABLE=1 cargo test --locked -p clyote --no-default-features --features "$source_features" --test integration "$test" -- --ignored --exact --nocapture
  done
fi
# Each loop above passed only after the harness check saw exactly one passing test, so this counts
# tests that ran. It fails when none did, as an empty list or a mode that selects nothing would.
if ((${#failed[@]} > 0)); then
  echo "PostgreSQL gate: ${#failed[@]} of $((executed + ${#failed[@]})) tests failed:" >&2
  printf '  %s\n' "${failed[@]}" >&2
  # The exit status of the first failing cargo run is kept, as before; a test that ran but was not
  # exactly one passing test exits 1.
  exit "$((cargo_status != 0 ? cargo_status : 1))"
fi
echo "PostgreSQL gate: $executed tests ran, each checked to be exactly one passing test; none skipped."
if ((executed == 0)); then
  echo 'PostgreSQL gate: no test ran, so the run proves nothing.' >&2
  exit 1
fi
