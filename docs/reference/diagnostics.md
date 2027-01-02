# Clyote diagnostic codes

This page is generated from the Clyote and `clyote enrich` registry TSV files. Do not edit it by hand. Regenerate it with `cargo test -p clyote-core --test diagnostic_registry regenerate_reference -- --ignored`.

1117 codes in 121 families.

## adapter

| Code | Meaning | Action |
| --- | --- | --- |
| `adapter_not_compiled` | The selected destination type is not compiled into this build. | Use a clyote ops build with the feature of that type enabled. |
| `adapter_setup_failed` | The source or destination of the run could not be set up. | Check the pipeline with check, then run again. |

## allow

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-ALLOW-PATH-UNKNOWN` | An allow_input entry starts with a name that is not an input column, so nothing it names would reach the model. | Start each entry with an input column; a path continues with keys of nested objects joined by dots. |

## analysis

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-ANALYSIS-AUTOMATIC-DUPLICATE` | An automatic field is listed twice in the analysis. | List each built-in field once. |
| `ENR-ANALYSIS-AUTOMATIC-UNKNOWN` | An automatic field is not one `clyote enrich` has: the built-in fields are summary and sentiment. | Use summary or sentiment, or write the field as a manual field under fields. |
| `ENR-ANALYSIS-FIELD-DUPLICATE` | Two fields of one analysis produce a column of the same name. | Rename one of the fields, or remove the automatic field it repeats. |
| `ENR-ANALYSIS-FIELD-INVALID` | A manual field is not a JSON-schema property `clyote enrich` can use: its name, type, enum or instruction is malformed. | Give each field a lower-case name and one JSON type, or a pair with null; give enum as a non-empty list of strings. |
| `ENR-ANALYSIS-FIELDS-EMPTY` | The analysis asks for no automatic and no manual field, so there is nothing to answer. | List at least one automatic field or one manual field. |
| `ENR-ANALYSIS-GROUP-INVALID` | A group is malformed: it names a field the analysis does not have, or a field that is already in another group. | Name only fields of the analysis, and put each field in at most one group. |

## api

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-API-BUDGET-MATCHER-UNSUPPORTED` | An API budget request matcher declares a field or value outside its supported subset. | Declare only a method token, an https url_base origin, a path_pattern, literal params and headers, and a weight from 1 to 1000000000. |
| `CLY-API-BUDGET-POLICY-INVALID` | An API budget policy has an unsupported type, or an invalid period, call limit, rate, or matcher weight. | Use a supported policy type with a valid period and call limit, and keep every matcher weight at or below its limit. |
| `CLY-API-BUDGET-REGEX-INVALID` | An API budget path_pattern does not compile within Clyote's limits, or uses look-around or backreferences. | Use a path_pattern of at most 512 bytes that the Rust regex engine compiles, without look-around or backreferences. |
| `CLY-API-BUDGET-TEMPLATE-UNSUPPORTED` | An API budget rate limit or matcher weight template reads a clock, stream, or secret value, or does not render to a positive integer. | Build the template from non-secret pipeline config only, so that it renders to a positive integer. |
| `CLY-API-BUDGET-UNSUPPORTED` | The api_budget block is outside its limits for policies, header names or status codes, or has a field it does not take. | Give at most 64 policies and 64 rate_limit_statuses, header names that are tokens, and no other field. |

## async

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-ASYNC-DOWNLOAD-ORIGINS-INVALID` | async_download_origins must be a list of at most 16 origins, each written https://host or https://host:port with no path, query, fragment or credentials. | List at most 16 origins in async_download_origins, each as https://host or https://host:port, with no path, query, fragment or credentials. |

## attachments

| Code | Meaning | Action |
| --- | --- | --- |
| `attachments_decode_failed` | A committed object could not be decoded. | Check the object format and integrity before retrying. |
| `attachments_descriptor_invalid` | The attachment descriptor is invalid. | Correct the descriptor fields and validate the pipeline. |
| `attachments_failure_receipt_failed` | Could not persist an attachment failure receipt. | Check receipt storage access and retry the attachment scan. |
| `attachments_gap_receipt_failed` | Could not persist an attachment gap receipt. | Check receipt storage access and retry the attachment scan. |
| `attachments_inventory_invalid` | The attachment inventory is invalid. | Check inventory integrity and rebuild it from the committed source if necessary. |
| `attachments_limit_exceeded` | The attachment scan exceeded a configured limit. | Narrow the scan or raise the applicable limit before retrying. |
| `attachments_output_failed` | Could not serialize the attachment report. | Check the report inputs and retry. |
| `attachments_payload_invalid` | The attachment payload is invalid. | Check that the source payload matches the configured attachment descriptor. |
| `attachments_payload_missing` | The attachment payload is missing. | Check that the committed source retains the payload the descriptor selects. |
| `attachments_pointer_changed` | The source pointer changed during the attachment scan. | Retry against the current committed source. |
| `attachments_pointer_invalid` | The source pointer is invalid. | Check control state integrity before retrying. |
| `attachments_pointer_unavailable` | The source pointer could not be read. | Check the source location and storage access. |
| `attachments_run_receipt_failed` | Could not persist the attachment run receipt. | Check receipt storage access and retry the attachment scan. |
| `attachments_schema_unavailable` | The attachment source schema could not be read. | Check that the committed schema exists and is readable. |
| `attachments_schema_unsupported` | The source schema cannot be used for an attachment scan. | Use a source with a supported payload schema. |
| `attachments_scope_invalid` | The attachment source or storage scope is invalid. | Verify the pipeline, stream and storage scope. |
| `attachments_snapshot_changed` | The committed source snapshot changed during the scan. | Retry against the current committed snapshot. |
| `attachments_source_invalid` | The committed attachment source contains invalid data. | Check that committed records match the descriptor and source schema. |
| `attachments_source_unavailable` | The committed attachment source could not be read. | Check source storage access and object availability. |
| `attachments_stream_missing` | The selected attachment stream is missing from the committed view. | Select a stream present in the committed source. |
| `attachments_timeout` | The attachment scan ran out of time. | Narrow the scan or increase its timeout before retrying. |
| `attachments_transport_unavailable` | The HTTP transport for attachment retrieval could not start. | Check the runtime and TLS configuration. |
| `attachments_view_invalid` | The committed view cannot be scanned. | Check the committed view and its source schema. |

## auth

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-AUTH-API-KEY-BODY-UNSUPPORTED` | API-key body injection is not body_json injection with a static field_name on a POST requester. | Use inject_into body_json with a static field_name, on a POST requester whose body, if any, is a JSON object. |
| `CLY-AUTH-HEADER-UNSAFE` | An authenticator's credential header is not an RFC 9110 token, or is a header Clyote never sets. | Use an RFC 9110 header name other than Host, Content-Length, Transfer-Encoding, Content-Type, or Connection. |
| `CLY-AUTH-HMAC-UNSUPPORTED` | An HMAC signer uses a field, value or text to sign outside the supported subset, or runs where it cannot sign. | Give a secret, a signature_header and a string_to_sign that reads a request placeholder; set only the documented fields; keep it off jobs. |
| `CLY-AUTH-JWT-SECRET-TEMPLATE` | A JWT header, claim, or header_prefix template reads a secret, which would be sent in cleartext. | Build JWT templates from non-secret config only, and keep the signing key out of them. |
| `CLY-AUTH-JWT-UNSUPPORTED` | A JWT authenticator uses an algorithm, token_duration, template, or request option outside the supported subset. | Use a supported JWT algorithm and a token_duration of 1 to 86400 seconds, with config-only templates. |
| `CLY-AUTH-OAUTH-ENDPOINT-CONFIG-UNSAFE` | A config value in the OAuth token_refresh_endpoint has a character that is not safe in a URL component. | Use config values with no slash, question mark, hash, at sign, backslash, colon, percent, whitespace, or control character. |
| `CLY-AUTH-OAUTH-ENDPOINT-UNSAFE` | The OAuth token_refresh_endpoint is not an https URL built from non-secret config, without query, userinfo, or fragment. | Set token_refresh_endpoint to an https URL without query, userinfo, or fragment, built from non-secret config only. |
| `CLY-AUTH-OAUTH-PROFILE-ASSERTION` | An OAuth `profile_assertion` needs `use_profile_assertion: true` and a `JwtAuth`. | Set use_profile_assertion: true together with a JwtAuth block, or remove the profile_assertion. |
| `CLY-AUTH-OAUTH-REFRESH-TOKEN-UPDATER` | An OAuth token_rotation is malformed, or its refresh_token_config_path is not the grant's refresh_token secret. | Set refresh_token_name and the config paths to strings on a refresh_token grant, naming the grant's refresh_token secret. |
| `CLY-AUTH-OAUTH-UNSUPPORTED` | An OAuth authenticator uses a field, header, or template outside the supported refresh-token, client-credentials, and access-token forms. | Use a supported OAuth form, refresh-token, client-credentials, or access-token, with only its supported fields. |
| `CLY-AUTH-OPTION-COLLISION` | Token authentication conflicts with a request option; remove one of the duplicate fields. | Keep either the token authentication or the request option or body field that sets the same place, and remove the other. |
| `CLY-AUTH-SELECTIVE-CHILD-UNSUPPORTED` | The authenticator a selective authenticator selects is one Clyote does not run, such as a custom or rate-limited one. | Select an authenticator Clyote runs; custom and rate-limited multiple-token authenticators are rejected. |
| `CLY-AUTH-SELECTIVE-SELECTION-MISSING` | The auth_selection_path names no value in the pipeline's non-secret config. | Add a non-secret config value at auth_selection_path, or correct the path. |
| `CLY-AUTH-SELECTIVE-SELECTION-UNKNOWN` | The value at auth_selection_path names no entry of the selective authenticator's authenticators map. | Set the config value at auth_selection_path to a key of authenticators. |
| `CLY-AUTH-SELECTIVE-UNSUPPORTED` | A selective authenticator lacks a non-empty auth_selection_path or an authenticators map, or sets another field. | Give the selective authenticator a non-empty auth_selection_path of strings and an authenticators map, and no other field. |
| `CLY-AUTH-SESSION-ENDPOINT-CONFIG-UNSAFE` | A config value in a session login or validation URL has a character that is not safe in a URL component. | Use config values with no slash, question mark, hash, at sign, backslash, colon, percent, whitespace, or control character. |
| `CLY-AUTH-SESSION-ENDPOINT-UNSAFE` | A session login or validation URL is not an https URL built from non-secret config, without query, userinfo, or fragment. | Set the login and validation URLs to https URLs without query, userinfo, or fragment, built from non-secret config only. |
| `CLY-AUTH-SESSION-UNSUPPORTED` | A session token authenticator uses a field or login form outside the supported subset. | Use a session login form inside the supported subset that the message lists. |
| `CLY-AUTH-SIGV4-UNSUPPORTED` | A SigV4 signer is refused where Clyote cannot sign every request it sends. | Set access_key_id, secret_access_key, region and service, optionally session_token and content_type, and no other field; service is never s3. |
| `CLY-AUTH-TOKEN-POOL-UNSUPPORTED` | A token pool uses a field, a credential or a place outside the supported subset. | Give two to sixteen different secret config keys as credentials, set only header, prefix and default_rest_seconds, and keep the pool off jobs and files. |

## authentication

| Code | Meaning | Action |
| --- | --- | --- |
| `auth_failed` | The server did not accept the credential. | Check the secret the Pipeline names and the rights of its owner. |
| `oauth_token_missing` | The token server answered without an access token. | Check the token URL and the client credentials. |
| `session_token_missing` | The login answer held no session token. | Check the login URL and its credentials. |

## backfill

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-BACKFILL-NAME` | A --backfill name is not an analysis field or a classification that can run, so there is nothing it could fill. | Name an analysis field or a classification whose taxonomy is approved; the detail lists them. |

## batch

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-BATCH-JOB-FAILED` | A batch job failed or expired, was submitted once more and failed again, so the window failed and committed nothing. | Read the provider's job state, fix the cause (quota, model, input), then run again: the collected answers are cached. |
| `ENR-BATCH-REQUIRES-BATCH-MODE` | enrich.<stage>.batch is set but the mode is not batch. | Set enrich.<stage>.mode to batch, or remove enrich.<stage>.batch. |
| `ENR-BATCH-SCHEMA-TOO-LARGE` | The response schema of one call is larger than the record of a batch job holds, so the run stopped and committed nothing. | Ask for fewer fields or labels in the operation, or set enrich.<stage>.mode to online. |
| `ENR-BATCH-SUBMIT-FAILED` | The provider refused a batch job call (create, search or status), so the run stopped and committed nothing. | Check the model settings, the quota and the access of the Vertex service agent to the destination bucket. |

## bigquery

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-BIGQUERY-CONFIG-INVALID` | The BigQuery source pipeline has a missing or invalid config object or endpoint URL. | Provide project and dataset in source.config, and use https:// (or loopback) for endpoint if set. |
| `CLY-BIGQUERY-CURSOR-INVALID` | A BigQuery source stream cursor_field is not a safe SQL column identifier. | Set cursor_field to a valid column name. |
| `CLY-BIGQUERY-CURSOR-KIND-INVALID` | A BigQuery source stream cursor_kind is neither incrementing nor datetime, or is set without cursor_field. | Use cursor_kind: incrementing or datetime together with cursor_field. |
| `CLY-BIGQUERY-DESTINATION-INVALID` | The destination block or the schema of a BigQuery destination is invalid or unsupported. | Fix destination.config or the schema the message names; clyote show destination bigquery lists the values this destination takes. |
| `CLY-BIGQUERY-IDENTIFIER-INVALID` | A BigQuery project, dataset, table, or stream name is not a valid identifier. | Use valid BigQuery project, dataset, table, and stream identifiers. |
| `CLY-BIGQUERY-PRIMARY-KEY-INVALID` | A primary-key column must be in the BigQuery schema, not JSON; the deduped write modes also need it in `required` and without null. | Declare each primary-key column with one type, not an object or array; for a deduped write mode also list it in `required` of `output.schema`, without null. |
| `CLY-BIGQUERY-PRIMARY-KEY-UNSUPPORTED` | BigQuery primary keys must name top-level output columns. | Name only top-level output columns in the primary key. |
| `CLY-BIGQUERY-SCHEMA-INVALID` | A BigQuery source stream json_schema is not a JSON Schema object. | Set json_schema to a valid JSON Schema object. |
| `CLY-BIGQUERY-SELECTION-INVALID` | The BigQuery pipeline stream selection is invalid: missing, undeclared, duplicate, or bad sync_mode. | Select each declared stream once with sync_mode full_refresh or incremental. |
| `CLY-BIGQUERY-SOURCE-INVALID` | The BigQuery manifest has an unknown top-level field or a kind other than bigquery. | Set kind to bigquery and include streams. |
| `CLY-BIGQUERY-STREAM-DUPLICATE` | Two BigQuery source streams share one name. | Give each source stream a unique name. |
| `CLY-BIGQUERY-STREAM-INVALID` | A BigQuery source stream has a missing, mistyped, or unknown field. | Give each stream a valid name and only allowed fields. |
| `CLY-BIGQUERY-STREAMS-INVALID` | The BigQuery source must declare between 1 and 256 streams. | Declare between 1 and 256 streams in the manifest. |
| `CLY-BIGQUERY-TABLE-ADOPTION-REQUIRED` | A committed stream points at a table other than its pipeline-scoped target table. | Reset the stream, or re-point it to the pipeline-scoped target table. |
| `CLY-BIGQUERY-TABLE-METADATA-PERMISSION-DENIED` | BigQuery denied the read-only preflight that checks the ownership metadata of the destination table. | Grant the runtime identity read access to the destination table metadata. |
| `CLY-BIGQUERY-TABLE-NOT-OWNED` | An existing BigQuery table lacks this pipeline's clyote-pipeline label, so Clyote refuses it. | Use a table name that is free, or label the existing table for this pipeline once you have checked that nothing else owns it. |

## budget

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-BUDGET-EXHAUSTED` | The next model call would pass enrich.<stage>.limits.max_calls_per_run, so the run stopped and committed nothing. | Run again: the result cache keeps the paid work, and the next run makes only the calls that are missing. |

## cache

| Code | Meaning | Action |
| --- | --- | --- |
| `delete_cache` | An entry of the cache could not be deleted. | Check the permissions of the cache location and run the prune again. |

## circuit

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-CIRCUIT-OPEN` | The model failed too many calls in a row, or every row of the window failed on a retryable error, so nothing was committed. | Wait for the provider, then run again: the paid results are cached and only the missing calls are made. |

## classification

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-CLASSIFICATION-MODE-INVALID` | A classification is not exactly one of manual (labels and a taxonomy name and version) or smart (a taxonomy file). | Use taxonomy name and version with labels, or taxonomy file alone; propose and drift only with a file. |

## cli

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-CLI-PIPELINE-REQUIRED` | Name the pipeline. | Give its name or its file after the command. |

## clickhouse

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-CLICKHOUSE-DESTINATION-CONTROL-STATE-INVALID` | The control table, the claim of the run or a publication marker of ClickHouse does not match this run, or another run holds the claim. The step names which. | Run again once no other run of this pipeline is active. If it repeats, the step names the record that does not match. |
| `CLY-CLICKHOUSE-DESTINATION-DATABASE-FAILED` | ClickHouse refused, or the connection lost, a statement of the run; the step names which. | Check the server, the account privileges and the network, then run again. |
| `CLY-CLICKHOUSE-DESTINATION-INVALID` | The destination block or the schema of a ClickHouse destination is invalid. | Fix destination.config or the schema the message names; clyote show destination clickhouse lists the values this destination takes. |
| `CLY-CLICKHOUSE-DESTINATION-MISMATCH` | ClickHouse destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |

## client

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-CLIENT-CERTIFICATE-DYNAMIC-UNSUPPORTED` | A client certificate is not supported together with dynamic streams that resolve over HTTP. | Remove network.client_certificate, or declare the streams in the manifest instead of resolving them over HTTP. |

## columns

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-COLUMNS-INVALID` | A stream's columns list is empty, over 1000 entries, repeats a name or holds one that is not an identifier, or the source cannot narrow its reads. | List each column once as a plain identifier, 1 to 1000 names, or remove columns to read every column. |
| `CLY-COLUMNS-KEY-OMITTED` | A stream's columns list leaves out a primary-key column or the cursor column (and, for change capture, the change keys), so the run is refused. | Add the primary-key and cursor columns to the list, or remove columns to read every column. |
| `CLY-COLUMNS-UNKNOWN` | A stream's columns list names a column the stream's discovered schema does not hold, so the run is refused. | Correct the column name against the schema clyote list streams pipeline prints, or remove it from columns. |

## command

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-COMMAND-NOT-COMPILED` | A command exists in this release but was compiled out of this build, so it refuses with exit code 2 and names the Cargo feature. | Rebuild with the named Cargo feature enabled, or install a release binary that includes it. |
| `control_database_required` | This destination needs a local control database and none was given. | Name the database file the command asks for. |
| `control_database_unsupported` | This destination keeps no local control database. | Leave out the option that names one. |

## commit

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-COMMIT-APPEND-IDENTITY-MISMATCH` | An append would write under an output-schema or format identity other than the committed one; the stream's schema_drift policy decides which changes continue. | Set schema_drift to apply additive changes, or run clyote reset state pipeline <pipeline>.<key>, or use a new location. |
| `CLY-COMMIT-ARCHIVE-ENTRY-TOO-LARGE` | One history, outcome or audit entry is too large for any archive segment, so the commit pointer cannot shed it. | Reduce what one run records, for example by selecting fewer streams, so one entry fits an archive segment; see docs/operations/commit-pointer-archive.md. |
| `CLY-COMMIT-CANCELLED` | The commit was cancelled before its conditional write, so nothing was published. | Nothing was published. Run again; the next run starts from the committed state. |
| `CLY-COMMIT-CONCURRENT-MODIFICATION` | The commit pointer changed between this run's read and its conditional write, so the write was refused. | Run again; the next run starts from the committed state. |
| `CLY-COMMIT-CURSOR-STATE-TOO-LARGE` | The state to commit is larger than the commit pointer may hold. | Select fewer incremental streams, or split the pipeline into several pipelines, so its state fits the commit pointer. |
| `CLY-COMMIT-DESTINATION-NOT-COMPILED` | Control state names a destination type this build leaves out; the message names the Cargo feature that provides it. | Use a build that includes the destination type. |
| `CLY-COMMIT-DURABILITY-UNCONFIRMED` | A local store holds a write whose directory entry could not be confirmed on disk, and this read-only handle cannot recover it, so it returns no object. | Run a writable command on the local store, such as clyote run pipeline, so a writer syncs it and clears the marker. If the sync keeps failing, check the disk. |
| `CLY-COMMIT-FENCED-OWNER` | The run no longer owns the pipeline's lease, so its write is refused. | Run again once no other run holds the pipeline. |
| `CLY-COMMIT-FULL-REFRESH-ONLY` | The requested commit applies only to a full_refresh stream. | Select a stream whose sync_mode is full_refresh, or use a command that applies to incremental streams. |
| `CLY-COMMIT-GRANULARITY-INVALID` | commit_granularity is not often, window or run, or asks for commits during the run that the stream or destination cannot make. | Remove commit_granularity, or use it on one incremental stream with a stepped datetime cursor; often also takes oldest_first without a step. |
| `CLY-COMMIT-HISTORY-READ-CANCELLED` | Reading the commit history was cancelled before it finished. | Run the command again; reading the history writes nothing. |
| `CLY-COMMIT-HISTORY-READ-DEADLINE-EXCEEDED` | Reading the commit history did not finish within its deadline. | Retry, or narrow the range of history the command reads. |
| `CLY-COMMIT-HISTORY-READ-INVALID-SEGMENT` | A segment of the commit history fails verification or cannot be decoded. | Run clyote ops audit history pipeline NAME to name the segment that fails, and restore the control store from a copy if it is damaged. |
| `CLY-COMMIT-HISTORY-READ-STORAGE-FAILED` | The control store failed while a segment of the commit history was read. | Check storage availability and permissions, then retry. |
| `CLY-COMMIT-HISTORY-READ-UNREGISTERED-DESTINATION` | The commit history names a destination type this process has not registered. | Use a build that includes the destination type the history names, or run the command from the release that wrote it. |
| `CLY-COMMIT-INCREMENTAL-REQUIRES-APPEND` | An incremental stream must be committed with an append write mode. | Use append or append_deduped for the incremental stream. |
| `CLY-COMMIT-INVALID-LEASE-POLICY` | The lease duration and renewal settings are outside their allowed ranges. | Check the lease duration and renewal settings. |
| `CLY-COMMIT-INVALID-PIPELINE-ID` | The pipeline id cannot name a control path. | Give the pipeline an id of lowercase letters, digits, hyphens and underscores, with no path separator or dot-segment. |
| `CLY-COMMIT-INVALID-POINTER` | The commit pointer cannot be decoded or fails its own consistency checks. | Check that the control location is the one this pipeline wrote and run clyote ops audit history pipeline NAME to see what fails; do not edit the pointer. |
| `CLY-COMMIT-INVALID-PREPARED-OUTPUT` | What the run staged does not match what it declared to commit, so nothing is committed and the state does not move. | Nothing was committed and the state did not move. Run again; if it repeats, check the destination's schema and format against the stream. |
| `CLY-COMMIT-LEASE-ALREADY-HELD` | Another run holds the pipeline's lease. | Wait for that run to end, or for its lease to expire. |
| `CLY-COMMIT-LEASE-EXPIRED` | The run's lease expired before its commit, so the commit is refused. | Run again; the next run starts from the committed state. |
| `CLY-COMMIT-OUTCOME-UNKNOWN` | A conditional commit pointer write may have landed, but its result could not be verified. | Verify the run with `clyote status pipeline` before retrying. |
| `CLY-COMMIT-POINTER-TOO-LARGE` | The commit pointer or a commit record would exceed its size limit. | Standard error names what grew. For the pointer, select fewer incremental streams or split the pipeline. For a commit record, do what it says about its files. |
| `CLY-COMMIT-PROVIDER-RECONCILIATION-REQUIRED` | The destination holds the effect of an earlier run that control state does not record yet; it must be reconciled first. | Run clyote status pipeline NAME to see what the earlier run did, and reconcile the destination with it before you run again. |
| `CLY-COMMIT-RENEWAL-TOO-EARLY` | A lease renewal was requested before its renewal interval had passed. | Run again; a lease renews only after its renewal interval has passed. |
| `CLY-COMMIT-RUN-ALREADY-TERMINAL` | The run already has a terminal outcome, which a later write cannot change. | Start a new run with a new idempotency key; this run already ended and its outcome cannot change. |
| `CLY-COMMIT-RUN-INDEX-UNAVAILABLE` | The commit pointer predates the run index, so there is no index to collect. | Run the pipeline once with this release so the commit pointer gains its run index, then repeat the command. |
| `CLY-COMMIT-RUN-RECORD-INTEGRITY` | A run record does not match the digest or size that control state records for it. | Run clyote ops audit history pipeline NAME to find the damaged record, and restore the control store from a copy; do not edit records. |
| `CLY-COMMIT-RUN-RECORD-INVALID` | A run record cannot be decoded or lacks a required field. | Run clyote ops audit history pipeline NAME to find the record, and restore the control store from a copy if it is damaged. |
| `CLY-COMMIT-SINGLE-STREAM-REQUIRED` | The requested commit needs a pipeline that selects exactly one stream. | Select exactly one stream in the pipeline, or use a pipeline file that selects one. |
| `CLY-COMMIT-STAGING-LIMIT-EXCEEDED` | A staging listing holds more objects than the operation may retain, so garbage collection deletes nothing. | Nothing was deleted. Run clyote ops clean pipeline --max-objects with a larger limit, or narrow the scope, then run it again. |
| `CLY-COMMIT-STORE-FAILURE` | The control store failed or refused a read or a write. The provider's text is never printed. | Check storage availability and permissions, then retry. |
| `CLY-COMMIT-UNREGISTERED-DESTINATION` | Control state names a destination type or prefix that is neither built in nor registered in this process. | Use a build that includes the destination type or prefix the control state names, or run the command from the release that wrote it. |
| `CLY-COMMIT-VIEW-MATERIALIZATION-LIMIT-EXCEEDED` | Reading the committed view would exceed its materialization bound. | Read less of the view: select one stream, or use clyote export pipeline --limit instead of materializing the whole view. |
| `commit_concurrent_modification` | Another writer changed the control pointer while this run was committing. | Run the pipeline again; if it repeats, check for a second process that writes the same pipeline. |
| `commit_cursor_state_too_large` | The stored state of the pipeline would exceed its size limit. | Narrow incremental.step or split the stream so fewer partitions are tracked, then run again. |
| `commit_failed` | The commit operation failed. | Check the operation logs and control store before retrying. |
| `commit_outcome_unknown` | The commit may have landed, but its result could not be verified. | Verify the run with `clyote status pipeline` before retrying. |
| `commit_pointer_too_large` | The control pointer would exceed its size limit. | Reduce the streams or retained history of the pipeline; see the commit pointer archive guide. |
| `terminal_outcome_mismatch` | The run ended with another outcome than the one its attempt had recorded. | Check status before running again, and investigate the control state. |

## companion

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-COMPANION-INCOMPATIBLE` | The selected executable failed its identity check or reported a different product or version. | Install the expected companion from the same release as clyote and point the binary override at its absolute path. |
| `CLY-COMPANION-NOT-FOUND` | A command this build of clyote leaves out was asked for, and no override or file beside clyote gives it; PATH is not searched. | Use a clyote with that command built in (the default), or set CLYOTE_TRANSFORM_BIN, CLYOTE_ENRICH_BIN, CLYOTE_OPS_BIN or CLYOTE_MCP_BIN to its path. |
| `CLY-COMPANION-START-FAILED` | The executable for a transform stage or for enrich, ops or mcp passed its check, but the system refused to start it. | Check that the file is a program of this platform and from the same release as clyote, then run it directly to see the reason. |

## config

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-CONFIG-FILE-REFUSED` | A file of the project stops the publication: it looks like a key, leaves the project through a link, or is too large. | Move the named file out of manifests/ and pipelines/, or give its value as a secret such as env:VARIABLE, and publish again. |
| `CLY-CONFIG-LOCAL-DESTINATION` | A pipeline of a published version writes, or keeps its records, on this machine's disk, in a temporary folder. | Run it from the project folder, or use a destination that keeps its records outside this machine. |
| `CLY-CONFIG-LOCATION-INVALID` | The config location is not a project folder or a gs://, s3://, az:// or postgres:// address, or this command cannot use one. | Give the form that the message names. |
| `CLY-CONFIG-NOT-PUBLISHED` | The config location has no published version, or not the one asked for. | Publish with clyote publish config, or take a number from clyote list config-versions. |
| `CLY-CONFIG-OUTCOME-UNKNOWN` | The store answered neither yes nor no to a publication that was sent, and reading it did not settle it. | Run clyote list config-versions before publishing again; publishing what is already current writes nothing. |
| `CLY-CONFIG-PUBLISH-INVALID` | The project did not pass validation, so nothing was published. | Run clyote validate in the project, fix what it says, and publish again. |
| `CLY-CONFIG-STORE-UNAVAILABLE` | The store of the config location could not be opened, read or written. | Check the address, the credentials, the network and the rights on the bucket or on the config tables. |
| `CLY-CONFIG-VERSION-DAMAGED` | The files of a published version do not match its digest or its limits, so nothing was read. | Publish the project again, and check who can write the bucket prefix or the config tables. |
| `CLY-CONFIG-VERSION-MOVED` | Another publication became current while this one was being prepared; nothing was changed. | Run clyote publish config again; add --plan to see first what differs from the new current version. |

## configuration

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-CONFIGURATION-INVALID` | The Pipeline or its configuration failed validation. | Run clyote validate against the same pipeline and fix the diagnostics. |
| `configuration_invalid` | The selected configuration failed validation. | Run clyote validate against the same pipeline and fix the diagnostics. |
| `cursor_type_invalid` | The cursor field is not declared with a type that can be ordered. | Declare the field in output.schema as integer, number, string date or date-time. |
| `gcs_endpoint_invalid` | The Cloud Storage endpoint in the environment is not usable. | Unset the variable or give a loopback address. |
| `insecure_http_non_loopback` | Plain HTTP is allowed only to this machine. | Use an https address. |
| `missing_host` | The address of the destination has no host. | Write the address with a host name. |
| `primary_key_invalid` | A stream that keeps one version of each record has no usable primary key. | Name the primary key of the stream. |
| `table_name_conflict` | Two streams would be written to one table, or to a table Clyote keeps for itself. | Change the table prefix or select one of the streams. |
| `table_name_invalid` | A stream name cannot be used as a table name of this database. | Change the table prefix or the stream name. |
| `tls_required` | This address needs TLS. | Use an https address. |
| `unsupported_scheme` | The address of the destination has a scheme that is not supported. | Use an https address. |

## contract

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-CONTRACT-VERSION-MISSING` | The destination holds data and no record of an output contract version this build reads, so nothing is read or written. | Put back output-contract/v3.json of the pipeline from a backup, or start in a new location. Nothing was changed. |
| `CLY-CONTRACT-VERSION-NEWER` | The destination holds data of a newer output contract version than this build writes, so it is refused before anything reads or writes it. | This destination was written by a newer version: upgrade this binary and its companions to that release, then run again. Nothing was changed. |

## control

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-CONTROL-CONFLICT` | The control block and CLYOTE_CONTROL_BUCKET name two different places for the run records. | Unset CLYOTE_CONTROL_BUCKET, or remove the block. Records of earlier runs are in the bucket the variable names. |
| `CLY-CONTROL-DESTINATION-UNSUPPORTED` | This destination commits its rows and the commit pointer in one transaction, so it takes no control block. | Remove the control block and control_secret. |
| `CLY-CONTROL-LOCATION-INVALID` | The control block of a destination cannot be used as written. | Name a gcs, s3 or azure_blob bucket, or postgres, with the settings that store needs. |
| `CLY-CONTROL-MOVED` | The control records are not where the document points or not there any more, or those found are not of the data beside it. | Do what the line above says: it names the settings to write, or how to start from the beginning. No command moves records. |
| `CLY-CONTROL-PLACE-REQUIRED` | This destination holds rows only and no place for the control records is given. | Write a `control` block with a gcs, s3 or azure_blob bucket, or postgres, in the destination, or set CLYOTE_CONTROL_BUCKET. |
| `control_bucket_invalid` | The value of CLYOTE_CONTROL_BUCKET is not a valid Cloud Storage bucket name. | Set CLYOTE_CONTROL_BUCKET to the name of the bucket alone, with no gs:// and no path. |
| `control_state_invalid` | The control state could not be validated. | Check the control location, pointer and manifest integrity. |
| `lease_lost` | The operation lost its control-store lease. | Check for a concurrent operation and retry once the pipeline is idle. |
| `lease_policy_invalid` | The configured lease policy is invalid. | Check the lease duration and renewal settings. |
| `view_materialization_limit_exceeded` | The committed view exceeded its materialization limit. | Narrow the requested view or increase its applicable limit. |

## data

| Code | Meaning | Action |
| --- | --- | --- |
| `cursor_value_invalid` | A record has a cursor value that is missing or of another type. | Check the cursor field of the source and its type in output.schema. |
| `json_serialize_failed` | A record could not be written as JSON. | Check the record of the stream the run names. |

## databricks

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-DATABRICKS-APPEND-OUTCOME-UNKNOWN` | An append to a Databricks table has an unknown outcome; the run stays active and is not submitted again without a check. | Run again; a later run retries only when the table's history shows no change. |
| `CLY-DATABRICKS-AUTH` | Databricks refused the credential of the destination. | Check the token or the OAuth client in destination.config and its secret. |
| `CLY-DATABRICKS-AUTH-CONFIG` | The Databricks destination names no valid authentication: a token secret, or an OAuth client id and secret. | Set exactly one authentication method in destination.config. |
| `CLY-DATABRICKS-CATALOG-MANAGED-REQUIRED` | The atomic publication needs catalog-managed Delta tables, and a table does not report the catalogManaged feature. | Use catalog-managed tables, or choose publication: separate. |
| `CLY-DATABRICKS-COLUMN-NAME` | A schema property would collide with a Clyote control column or with another column that differs only in case. | Rename the property or exclude it from the schema. |
| `CLY-DATABRICKS-COLUMN-TYPE` | A schema property has a type that no Databricks column type represents. | Declare the property with a supported type, or as an object stored as a string or variant. |
| `CLY-DATABRICKS-CONFIG` | A required setting of the Databricks destination is missing or not text. | Set the setting named in the diagnostic path. |
| `CLY-DATABRICKS-CONTROL-CONFLICT` | The control row of the Databricks destination is held by another run, or does not match this run. | Wait for the other run, or recover it with its original configuration. |
| `CLY-DATABRICKS-CURSOR-COLUMN` | A deduplicating stream ranks rows by a cursor field that is not a typed, comparable column of the schema. | Declare the cursor field in the schema with a type, or choose another cursor_field. |
| `CLY-DATABRICKS-DECIMAL` | A decimal property declares a precision or scale that Databricks cannot hold. | Declare a scale of at most 38 within the precision. |
| `CLY-DATABRICKS-HOST` | The Databricks host must be an https URL of a workspace host, with no path, query or credentials. | Write the host as https://<workspace host>. |
| `CLY-DATABRICKS-IDENTIFIER` | A catalog, schema, table or column name is empty, over 255 characters, or holds a control character. | Use another name. |
| `CLY-DATABRICKS-NESTED-TYPE` | nested_type of the Databricks destination is neither string nor variant. | Set nested_type to string or variant. |
| `CLY-DATABRICKS-OUTCOME-UNKNOWN` | The outcome of a Databricks statement is unknown: the response was lost or the poll timed out. | Run again; the recovery table decides from the control row whether it landed. |
| `CLY-DATABRICKS-PLAN` | The statements Clyote planned for this run are not valid, so nothing was sent. | Report the run with its configuration. |
| `CLY-DATABRICKS-PRIMARY-KEY` | A deduplicating stream has no primary key, or a key field is not a column of the schema that can serve as a key. | Declare the key fields as typed columns of the schema. |
| `CLY-DATABRICKS-PUBLICATION` | publication of the Databricks destination is neither atomic nor separate. | Set publication to atomic or separate. |
| `CLY-DATABRICKS-RECORD-SCHEMA` | The Databricks destination has no record schema with properties for a selected stream. | Declare the record schema in destination.config. |
| `CLY-DATABRICKS-RECOVER-WITH-ORIGINAL-CONFIG` | An active run of this pipeline was started with another configuration and must be recovered with that one. | Run with the Pipeline as it was when the run started. |
| `CLY-DATABRICKS-REJECTED` | Databricks rejected a request: permission, a missing warehouse, catalog or volume, or a malformed request. | Check the warehouse, catalog and volume names and the account's privileges. |
| `CLY-DATABRICKS-RESPONSE` | A Databricks response is not valid, is over 8 MiB, or was split into chunks, which Clyote does not read. | Report it with the statement's purpose; do not retry blindly. |
| `CLY-DATABRICKS-SCHEMA-MISMATCH` | A table of the destination has columns or types that differ from the record schema in a way Clyote does not change. | Restore the earlier schema, or migrate the table yourself. |
| `CLY-DATABRICKS-SEPARATE-OUTCOME-UNKNOWN` | In separate publication, a stream's statement has an unknown outcome, and the journal shows it may have landed. | Run again with the original configuration; the journal decides. |
| `CLY-DATABRICKS-STAGING` | The staging bucket, prefix or volume of the Databricks destination is not valid. | Correct staging_bucket, staging_prefix or staging_volume. |
| `CLY-DATABRICKS-STAGING-FILES` | A staged file of the run is not a plain Parquet file name inside the staging folder. | Report it; Clyote never stages such a name. |
| `CLY-DATABRICKS-STAGING-PATH` | A staged file's path has no folder, so it cannot be loaded. | Report it; Clyote never stages such a path. |
| `CLY-DATABRICKS-STATEMENT-FAILED` | Databricks ran a statement and it failed; nothing of the run was published. | Read the statement's error in the run output, fix the cause and run again. |
| `CLY-DATABRICKS-STOPPED` | The run was stopped or cancelled while a Databricks statement was running. | Run again. |
| `CLY-DATABRICKS-WRITE-MODE` | write_mode of the Databricks destination is not a known write mode. | Use append, append_deduped, overwrite or overwrite_deduped. |

## dedup

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-DEDUP-CURSOR-FORMAT-INCOMPATIBLE` | The cursor's source datetime formats cannot fill its typed destination column in a deduplicated mode. | Use source formats that match the column: %Y-%m-%d for date, zoned RFC 3339 for date-time, %s for integer. |
| `CLY-DEDUP-CURSOR-INVALID` | A record's required cursor value is absent, null, or incompatible with its typed destination column. | Give each record a cursor value of the column's type. If the source cannot, set write_mode: append for the stream (overwrite for a full load). |
| `CLY-DEDUP-CURSOR-SCHEMA-MISMATCH` | A deduplicated stream's cursor_field names no field declared in the stream's local schema. | Set cursor_field to a field declared in the stream's local schema. |
| `CLY-DEDUP-CURSOR-TEMPLATED` | A deduplicated stream's cursor_field is a template, but ranking rows needs a static field name. | Set cursor_field to a static field name, not a template. |
| `CLY-DEDUP-CURSOR-UNTYPED` | A deduplicated stream with a cursor has a cursor field that is not a typed destination column. | Make the cursor field a typed destination column: integer, or string with format date or date-time. |
| `CLY-DEDUP-PRIMARY-KEY-MISSING` | A record has a missing or null primary-key value, so a deduplicated mode rejects it. | Give every record a value at each primary_key path. If the source cannot, set write_mode: append for the stream (overwrite for a full load). |

## destination

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-DESTINATION-BUCKET-INVALID` | Object destination data storage namespace is invalid. | Set the bucket, container or path in destination.config to a valid name for its storage type. |
| `CLY-DESTINATION-BUCKET-REQUIRED` | Object destination requires a data storage namespace. | Add the bucket, container or path to destination.config. |
| `CLY-DESTINATION-CHECK-DEADLINE` | The destination check was given a zero timeout, so it does not run. | Pass a --timeout-seconds value above zero. |
| `CLY-DESTINATION-CHECK-FAILED` | The live access check of the destination failed. The destination type does not print its error detail. | Check the destination location and the credentials in secrets with the access a run would have, then run clyote check pipeline <pipeline> again. |
| `CLY-DESTINATION-COMPACTION-INVALID` | compact_every_runs must be a whole number from 1 to 1000, with write_mode append_deduped and an incremental stream selected. | Set compact_every_runs to a whole number from 1 to 1000, with write_mode append_deduped and an incremental stream selected. |
| `CLY-DESTINATION-COMPRESSION-INVALID` | The compression or compression_level setting is not supported by the object destination's format. | Avro snappy, deflate, zstd, none; Parquet snappy, zstd, gzip, lz4, none; ORC snappy, zstd, lz4, none; CSV, JSON Lines none; levels need deflate, gzip or zstd. |
| `CLY-DESTINATION-CONFIG-INVALID` | The merged destination of a Pipeline fails a document check of its destination type. | Correct the destination block of the Pipeline to match `clyote show destination <id>`. |
| `CLY-DESTINATION-CONTRACT-INVALID` | The destination block of an object destination and the selected write modes are inconsistent. | Align destination.config with the write modes of the selected streams; the message names the setting that conflicts. |
| `CLY-DESTINATION-DATE-PARTITIONING-INVALID` | The date_partitioning setting or its effective output schema is invalid for this destination or stream. | Use a nonempty source_path, a date or date-time source_type, direct layout, run-level publication, immediate compaction, and no full-refresh continuation. |
| `CLY-DESTINATION-DECIMAL-INVALID` | decimal needs precision from 1 to 38 and scale from 0 to precision, no other keys, and no stream with a schema, write_mode or date_partitioning of its own. | Set decimal precision from 1 to 38 and scale from 0 to the precision, no other keys, and no stream with its own schema, write_mode or date_partitioning. |
| `CLY-DESTINATION-EMPTY-OVERWRITE-POLICY-INVALID` | reject_empty_overwrite must be a boolean. | Set reject_empty_overwrite to true or false. |
| `CLY-DESTINATION-EMPTY-PART-INVALID` | empty_part must be a boolean and requires format parquet and a table that is not iceberg. | Set empty_part to true only with format parquet and no iceberg table, or remove it. |
| `CLY-DESTINATION-EVENTS-ATTRIBUTES-INVALID` | The events attributes are not a map of names to row templates, name a ce- or content-type attribute, or number more than 95. | Fix the events attributes. |
| `CLY-DESTINATION-EVENTS-CONDITION-INVALID` | The events condition is empty, is not a record filter condition, or reads something other than the row. | Fix the events condition. |
| `CLY-DESTINATION-EVENTS-FIELD-UNKNOWN` | The events block has a field that it does not accept. | Remove the field. |
| `CLY-DESTINATION-EVENTS-INVALID` | The events block is not an object. | Write events as an object with topic and key. |
| `CLY-DESTINATION-EVENTS-KEY-INVALID` | The events key is not a record template that reads only the row. | Fix the events key. |
| `CLY-DESTINATION-EVENTS-KEY-REQUIRED` | The events block has no key. | Add a key template such as record['id']. |
| `CLY-DESTINATION-EVENTS-NOT-COMPILED` | The destination has an events block, and this build leaves out the events feature, so the block is refused. | Rebuild with the events feature, or remove the events block. |
| `CLY-DESTINATION-EVENTS-ORDERING-INVALID` | The events ordering flag is not true or false, so the block is refused. | Set ordering to true or false, or remove it. |
| `CLY-DESTINATION-EVENTS-ORDERING-UNSUPPORTED` | The events ordering flag is true, but this release does not order events, so the block is refused. | Remove ordering or set it to false. Order needs a regional endpoint, which this release does not use. |
| `CLY-DESTINATION-EVENTS-SOURCE-INVALID` | The events source is not a URI-reference of at most 1024 bytes, carries credentials, or is a reference to a secret. | Set source to a URI-reference that names this pipeline, with no credentials. |
| `CLY-DESTINATION-EVENTS-SOURCE-REQUIRED` | The events block has no source, the CloudEvents source every event carries. | Add a source such as urn:clyote:example-org:pipelines:example-pipeline. |
| `CLY-DESTINATION-EVENTS-TOPIC-INVALID` | The events topic is missing, empty, malformed for its provider, or has spaces or control characters. | Set the topic to a valid topic name. |
| `CLY-DESTINATION-FORMAT-FEATURE-UNSUPPORTED` | A csv, orc or jsonl destination cannot be compacted: flat-parts --compact merges Parquet files only. | Remove --compact for a csv, orc or jsonl destination, or write the stream as Parquet to compact it. |
| `CLY-DESTINATION-FORMAT-INVALID` | Destination format must be avro, parquet, csv, orc, or jsonl. | Set format to avro, parquet, csv, orc or jsonl. |
| `CLY-DESTINATION-ICEBERG-CATALOG-INVALID` | The catalog must be biglake with an https uri and a non-empty warehouse. | Set iceberg.catalog to a catalog of type biglake with an https uri and a non-empty warehouse. |
| `CLY-DESTINATION-ICEBERG-COMPACTION-INVALID` | append_deduped on an Iceberg table needs compact_every_runs 1, so each snapshot is duplicate-free. | Set compact_every_runs to 1 for write_mode append_deduped on an Iceberg table. |
| `CLY-DESTINATION-ICEBERG-FORMAT-INVALID` | An Iceberg table writes Parquet data files. | Set format to parquet for an Iceberg table. |
| `CLY-DESTINATION-ICEBERG-GLUE-INVALID` | The AWS Glue catalog settings break a Glue rule: account ID, s3 destination, table location or lowercase names. | Set warehouse to the 12-digit account ID, use an s3 destination and iceberg.table_location, and use lowercase names. Unverified. |
| `CLY-DESTINATION-ICEBERG-IDENTIFIER-INVALID` | Iceberg names are 1-128 letters, digits, underscores or hyphens; a namespace has up to 8 dot-separated levels; a table may hold one {stream}. | Use a name or template that meets the rule, and select streams whose table names differ. |
| `CLY-DESTINATION-ICEBERG-INVALID` | An Iceberg table requires iceberg.catalog, iceberg.namespace and iceberg.table. | Set iceberg.catalog, iceberg.namespace and iceberg.table in destination.config. |
| `CLY-DESTINATION-ICEBERG-NOT-COMPILED` | The destination writes an Apache Iceberg table, and this build leaves out the iceberg feature, so the table is refused. | Rebuild with the iceberg feature, or remove the Iceberg table settings. |
| `CLY-DESTINATION-ICEBERG-PARTITIONING-INVALID` | An Iceberg table takes date_partitioning in the output block only; a stream cannot set its own. | Move date_partitioning to the Pipeline's output block and remove it from the stream. |
| `CLY-DESTINATION-ICEBERG-STREAM-COUNT` | A plain iceberg.table publishes exactly one selected stream; a {stream} template publishes each selected stream to its own table. | Select one stream, or write iceberg.table as a template with one {stream}. |
| `CLY-DESTINATION-ICEBERG-WAREHOUSE-INVALID` | The Iceberg warehouse is not a BigLake warehouse URI. | Set the warehouse to bl://projects/PROJECT/catalogs/CATALOG. |
| `CLY-DESTINATION-ICEBERG-WRITE-MODE-INVALID` | An Iceberg table supports append, append_deduped, overwrite and overwrite_deduped. | Set write_mode to append, append_deduped, overwrite or overwrite_deduped for an Iceberg table. |
| `CLY-DESTINATION-INCREMENTAL-MERGE-INVALID` | incremental_merge must be a boolean and requires an unpartitioned incremental stream with write_mode append_deduped and compact_every_runs 1. | Set incremental_merge to true only when an unpartitioned incremental stream writes append_deduped with compact_every_runs 1. |
| `CLY-DESTINATION-LAYOUT-INVALID` | The destination layout is not staging or flat_parts. | Set layout to staging, set it to flat_parts, or remove it. |
| `CLY-DESTINATION-LAYOUT-WITH-ICEBERG` | The destination asks for layout flat_parts and an Iceberg table, which are not combined. | Remove layout flat_parts, or remove table iceberg. |
| `CLY-DESTINATION-MAPPING-INVALID` | The destination output schema has a type, properties, or required list that is not a valid object schema. | Declare the output schema as an object with explicit properties and a required list of unique declared property names. |
| `CLY-DESTINATION-MAPPING-UNSUPPORTED` | A destination property has a type, decimal precision, or Avro field name that the output format cannot write. | Use a supported scalar type, a decimal precision of 1 to 38 with scale not above it, and valid Avro field names for avro. |
| `CLY-DESTINATION-METADATA-COLLISION` | A source schema property has the name of a metadata column that Clyote reserves in the destination. | Rename the source property that matches a reserved destination metadata column. |
| `CLY-DESTINATION-OPERATION-UNSUPPORTED` | The destination type does not implement the requested operation in this build. | Select a pipeline whose destination type supports the command; the output names the refused type. |
| `CLY-DESTINATION-OPTION-UNSUPPORTED` | The requested operation does not support this option of the destination block. | Remove the option the message names from destination.config, or use a destination type that supports it. |
| `CLY-DESTINATION-PATH-INVALID` | The destination path is no clean path: an empty or dot segment or the like; for a bucket, also when written with prefix or raw_path. | Write a clean path: local, absolute or relative to its YAML; bucket, folder names such as warehouse/shop, with no prefix and no raw_path. |
| `CLY-DESTINATION-PATH-RELATIVE` | A local destination received a relative path without its document directory. | Load the destination through its YAML document so relative paths resolve from that file. |
| `CLY-DESTINATION-PATH-REQUIRED` | A local destination has no path and none can be derived, since there is no home folder or CLYOTE_CONFIG_DIR, so it names no directory for its data. | Set HOME or CLYOTE_CONFIG_DIR, or set path to the store directory, absolute or relative to the destination YAML. |
| `CLY-DESTINATION-PAYLOAD-RESERVED` | The destination schema declares _clyote_record_json, a property Clyote reserves for unmapped source fields. | Rename or remove the _clyote_record_json property from the destination schema. |
| `CLY-DESTINATION-PREFIX-INVALID` | Object prefix must be relative and cannot contain dot-segments or backslashes. | Set the prefix to a relative path with no dot-segments and no backslashes. |
| `CLY-DESTINATION-PREFIX-RESERVED` | The destination prefix starts with _clyote or a control directory, where Clyote keeps its own records. | Choose a prefix whose first segment is not _clyote, pipelines, runs, commits, outcomes or maintenance. |
| `CLY-DESTINATION-RAW-PATH-INVALID` | The output raw_path is not one path segment of letters, digits, dots, underscores or hyphens starting with a letter or a digit. | Set output.raw_path to a name such as orders, or remove it to use the source's name. |
| `CLY-DESTINATION-REGISTRATION-FAILED` | Destination type registration failed at startup. | Check the compiled features and retry. |
| `CLY-DESTINATION-RESUME-INVALID` | A resume_full_refresh or resume_max_age_seconds setting does not fit the write mode or the selected streams. | Correct the resume setting the message names, and use resume_full_refresh only with full-refresh streams. |
| `CLY-DESTINATION-SCHEMA-INCOMPATIBLE` | A column type no value of the manifest's schema can have, or, with record_as: json, streams that give a key column types one column cannot hold. | Give the column a type the manifest's schema allows, or remove the schema. Select streams with unlike key types in separate pipelines. |
| `CLY-DESTINATION-SCHEMA-INVALID` | Destination schema must be a valid self-contained JSON Schema; remote references are not loaded. | Make the destination schema a valid JSON Schema that holds every definition it uses, with no remote references. |
| `CLY-DESTINATION-SCHEMA-REQUIRED` | A selected stream has no schema: neither the source nor the pipeline declares one. | Declare output.schema, or the stream's schema, in the Pipeline document. |
| `CLY-DESTINATION-STORE-SHARED` | The directory of a local destination without path holds the state of a Pipeline of this id in another folder. | Write path, with a directory of its own; if the folder was renamed, delete the file the line above names. |
| `CLY-DESTINATION-TABLE-INVALID` | The destination table names no table format this build writes, so it must be files or a registered table format. | Set table to files or to a table format the message names. |
| `CLY-DESTINATION-TYPE-UNAVAILABLE` | This build has no runtime or specification for the destination type, so Clyote cannot check it. | Install a build that includes the destination type, or choose one this build has; clyote list destinations shows what it includes. |
| `CLY-DESTINATION-UNSUPPORTED` | The destination type is not registered in this build. | Set destination type to one of the supported types the message names. |
| `CLY-DESTINATION-WRITE-MODE-INVALID` | Destination write_mode is invalid. | Set write_mode to a mode the destination supports; clyote show destination <id> lists them. |
| `CLY-DESTINATION-WRITE-MODE-UNSUPPORTED` | The requested operation does not support this destination write mode. | Run the operation on a pipeline whose write_mode supports it; clyote show destination <id> lists the modes. |
| `ambiguous_union_type` | A field of the schema has more than one type, which ClickHouse cannot hold in one column. | Give the field one type in output.schema of the Pipeline. |
| `append_identity_mismatch` | The rows already in the table were written under another identity. | Use a new table prefix or an empty table for this Pipeline. |
| `append_in_flight` | An earlier insert of this run is still going on in the database. | Wait for it to finish, then run again. |
| `append_layout_mismatch` | The table does not have the columns or types this run writes. | Look at the table for hand changes, or load into an empty table. |
| `append_publication_incomplete` | Only part of an earlier insert is in the table. | Run again; if it repeats, remove the rows of that run from the table first. |
| `checkpoint_lease_expired` | The run held the pipeline too long before it could save its progress. | Run again; lower the batch size if it repeats. |
| `checkpoint_unsupported` | This destination cannot save progress in the middle of this run. | Run again without the option that asks for it, or use another destination. |
| `clickhouse_http_error` | The ClickHouse server answered a request of the run with an HTTP error status. | Check the database, the user's rights and the server's log, then run again. |
| `clickhouse_response_invalid` | ClickHouse gave an answer that could not be read. | Check the server version and the address, then run again. |
| `control_bucket_required` | This destination needs a bucket for its control records. | Set CLYOTE_CONTROL_BUCKET or add a control block to the destination. |
| `database_commit_failed` | The database refused the commit and undid it. | Check the database log and the user's rights, then run again. |
| `database_read_failed` | The database did not answer a read of the run. | Check that the database runs and the user may read, then run again. |
| `deduplication_limit_exceeded` | There are more rows to keep one version of than a run can count. | Read fewer records in one run. |
| `destination_adapter_unavailable` | This build or process has no destination of the type the pipeline names. | Check the destination type, and use a build that has it. |
| `destination_connection_failed` | The destination could not be reached or did not let Clyote in. | Check the host, port, user, password and database, then run again. |
| `destination_control_unavailable` | The control records of the destination could not be opened. | Check that the destination is reachable and the user may read and write it. |
| `destination_invalid` | The destination block of the pipeline cannot be used to open the destination. | Fix the destination config, such as its path, and validate the pipeline. |
| `destination_not_gcs` | The operation requires a GCS destination. | Select a pipeline with a GCS destination. |
| `destination_secret_pin` | The destination secret of the run is not the version that an unfinished run of the same stream used. | Finish or reconcile that run before the secret is changed, then run again. |
| `destination_write_failed` | The destination refused a write of the run. | Check the destination, its rights and its limits, then run again. |
| `http_transport_failed` | A request of the run to the destination got no response. | Check the destination address and the network, then run again. |
| `incremental_unsupported` | The destination does not take an incremental stream. | Use full_refresh for the stream, or a destination that keeps a cursor. |
| `raw_folder_claim_unavailable` | The folder of the raw files could not be marked as this pipeline's. | Check that the destination is reachable and writable, then run again. |
| `response_invalid` | The destination gave an answer that could not be read. | Check the address and the server version, then run again. |
| `staging_incomplete` | Not every row reached the staging table, so nothing was published. | Run again. |
| `staging_lost` | The staging tables of the run were lost with the database session. | Run again. |
| `table_not_owned` | A table with the name of the load exists and Clyote did not make it. | Change the table prefix, or remove that table. |

## devnull

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-DEVNULL-DESTINATION-INVALID` | The destination block of a devnull destination is invalid. | Check logging, test_destination_type, and write_mode in destination.config. |

## document

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-DOCUMENT-CANONICALIZATION` | Document cannot be represented as canonical JSON. | Replace values that have no canonical JSON form, such as a number out of range, then validate again. |
| `CLY-DOCUMENT-EXTRACT-INVALID` | The extract block of a Pipeline is not a mapping. | Write extract as a mapping that holds source, destination, streams and the other keys of the extraction. |
| `CLY-DOCUMENT-EXTRACT-REPEATED` | A Pipeline with an extract block writes one of its keys at the top level too. | Keep the key in one place: move it under extract, or merge it into the one already there. |
| `CLY-DOCUMENT-FIELD-MISPLACED` | output holds only pipeline-owned destination fields. | Check the spelling of the key. A destination setting goes in destination.config, and a stream setting in that stream's item of streams. |
| `CLY-DOCUMENT-ID-INVALID` | Document id must be a lowercase identifier using letters, digits, hyphens, and underscores. | Set id to a lowercase identifier of letters, digits, hyphens and underscores. |
| `CLY-DOCUMENT-INVALID-UTF8` | Document must be valid UTF-8. | Save the file as UTF-8 and validate again. |
| `CLY-DOCUMENT-KIND-INVALID` | Document must be a mapping that declares its kind. | Write the document as a mapping that declares api_version and kind at its top level. |
| `CLY-DOCUMENT-MALFORMED` | Document is not valid JSON or YAML. | Fix the syntax of the file. A YAML message names the line and the column. |
| `CLY-DOCUMENT-OUTPUT-PREFIX-INVALID` | Output prefix, table_prefix and raw_path must each be a string. | Set the output field to a string. |
| `CLY-DOCUMENT-TOO-LARGE` | Document exceeds the 16 MiB validation limit. | Split the document or remove parts it does not use; a document may hold at most 16 MiB. |
| `CLY-DOCUMENT-UNKNOWN-FIELD` | Document contains an unknown field; remove it or use a supported field. | Remove the field at the reported path, or replace it with a supported field. |
| `CLY-DOCUMENT-VERSION-INVALID` | Document api_version must be clyote/v1. | Set api_version to clyote/v1. |

## duckdb

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-DUCKDB-COLUMN-TYPE-UNSUPPORTED` | A column of a DuckDB source has a type that cannot be read without changing its values, such as TIME WITH TIME ZONE, TIME_NS or UHUGEINT inside another type. | Leave the column out with columns, or read a view that casts it to VARCHAR. |
| `CLY-DUCKDB-CONFIG-INVALID` | The DuckDB source pipeline has a missing or invalid config object or database path. | Provide a valid local database file path in source.config.path. |
| `CLY-DUCKDB-CURSOR-INVALID` | A DuckDB source stream cursor_field is not a safe SQL column identifier. | Set cursor_field to a valid column name. |
| `CLY-DUCKDB-CURSOR-KIND-INVALID` | A DuckDB source stream cursor_kind is not incrementing (datetime is not supported), or is set without cursor_field. | Use an integer cursor_field, or leave cursor_field out and read the stream with sync_mode full_refresh. |
| `CLY-DUCKDB-DESTINATION-CONTROL-STATE-INVALID` | The control tables, the commit pointer or the run record of the DuckDB database do not match this run. Nothing of the run was published. | Run again. If it repeats, the step names the record that does not match. |
| `CLY-DUCKDB-DESTINATION-DATABASE-FAILED` | DuckDB refused a statement of the run, or its database file could not be used; the step names which. Nothing of the run was published. | Check the database file, its free disk space and the access of the account to it, then run again. |
| `CLY-DUCKDB-DESTINATION-INVALID` | The destination block or the schema of a DuckDB destination is invalid. | Fix destination.config or the schema the message names; clyote show destination duckdb lists the values this destination takes. |
| `CLY-DUCKDB-DESTINATION-MISMATCH` | DuckDB destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |
| `CLY-DUCKDB-IDENTIFIER-INVALID` | A DuckDB schema, table, or stream name is not a safe SQL identifier. | Start each name with a letter or underscore and use only letters, digits, and underscores. |
| `CLY-DUCKDB-PATH-ELSEWHERE` | A relative DuckDB path is read from the Pipeline's folder. No file is there, and one is at that path of the current folder. | Move the database file to the Pipeline's folder, or write its absolute path in the Pipeline. |
| `CLY-DUCKDB-PRIMARY-KEY-INVALID` | A DuckDB source stream primary_key is not a non-empty list of safe column names. | Set primary_key to a non-empty array of simple column names. |
| `CLY-DUCKDB-SCHEMA-INVALID` | A DuckDB source stream json_schema is not a JSON Schema object. | Set json_schema to a valid JSON Schema object. |
| `CLY-DUCKDB-SELECTION-INVALID` | The DuckDB pipeline stream selection is invalid: missing, undeclared, duplicate, or bad sync_mode. | Select each declared stream once with sync_mode full_refresh or incremental. |
| `CLY-DUCKDB-SOURCE-EXTERNAL-FILE` | A view of a DuckDB source reads another file, which is refused unless source.config.external_files is true. | If you trust who made the database file, set source.config.external_files to true. |
| `CLY-DUCKDB-SOURCE-FILE` | The database file of a DuckDB source is not there, or DuckDB could not open it. | Check source.config.path: the file exists, is a DuckDB database and no other process holds it. |
| `CLY-DUCKDB-SOURCE-INVALID` | The DuckDB manifest has an unknown top-level field or a kind other than duckdb. | Set kind to duckdb and include streams. |
| `CLY-DUCKDB-SOURCE-QUERY-FAILED` | DuckDB could not run a read of a source. Its message is not shown, because it may hold data. | Run the same SELECT in DuckDB to see its message, check that no other process writes the file, then run again. |
| `CLY-DUCKDB-SOURCE-TABLE-MISSING` | A stream of a DuckDB source names a table that the database file does not have. | Correct the table of the stream, or point source.config.path at the database that holds it. |
| `CLY-DUCKDB-STREAM-DUPLICATE` | Two DuckDB source streams share one name. | Give each source stream a unique name. |
| `CLY-DUCKDB-STREAM-INVALID` | A DuckDB source stream has a missing, mistyped, or unknown field. | Give each stream a valid name and only allowed fields. |
| `CLY-DUCKDB-STREAMS-INVALID` | The DuckDB source must declare between 1 and 256 streams. | Declare between 1 and 256 streams in the manifest. |

## egress

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-EGRESS-ALLOW-HOSTS-INVALID` | network.allow_hosts must be a list of at most 16 entries, each a bare DNS name or IP address with no scheme, port, path, wildcard or whitespace. | Write each host as a bare DNS name or IP address, at most 16 entries. |
| `CLY-EGRESS-EXTRA-CA-FILE-INVALID` | network.extra_ca_file must be one absolute path of at most 1024 bytes, with no control character, to a PEM file of certificates. | Write an absolute path to a PEM file. It adds trusted roots and never turns certificate verification off. |
| `CLY-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED` | A source URL uses plain http:// for a host that the source's network.insecure_http_hosts does not list. | Use https://, or list the host in network.insecure_http_hosts. Data and credentials then travel unencrypted; use it for POC, tests, private networks. |
| `CLY-EGRESS-INSECURE-HTTP-HOSTS-INVALID` | network.insecure_http_hosts must list at most 16 hosts, each a name or IP address with an optional port, no scheme, path or wildcard, and no metadata host. | Write each host as a name or IP address with an optional port (host:port, or [ipv6]:port). Remove any cloud metadata name or address. |

## enrich

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-ENRICH-SKIP-INVALID` | The exclusion list or an input key is missing or invalid. | Fix the list and its key columns before the enrich stage runs. |
| `cache_failed` | The cache of model answers could not be read or written. | Check the storage of the cache and its permissions, then run again. |
| `checkpoint_failed` | The progress of the enrich stage could not be saved. | Check the destination and its permissions, then run again. |
| `dependency_failed` | An operation was skipped because an earlier one it reads failed. | Fix the earlier failure and run the stage again. |
| `drift_check_failed` | The check for a change of the model or instructions failed. | Run again; the rows of the stage are not changed. |
| `input_missing` | A row lacks a column the enrich stage reads. | Check the columns the stage names against the table it reads. |
| `spend_failed` | The record of what the stage spent could not be read or written. | Check the destination and its permissions; no model is called without it. |
| `taxonomy_unavailable` | The list of labels of the stage could not be read. | Check the taxonomy file or table the stage names. |

## eval

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-EVAL-SELECTION-INVALID` | An evaluation needs two or more distinct models and an operation of the table that reads text. | Name at least two models, an operation of one table, and an operation chain without audio. |
| `ENR-EVAL-SET-INVALID` | The labelled set cannot be read, is too large, or has a line that is not an object with the keys id, input and label. | Write one JSON object per line with a unique id, an input object and a label that is not null. |
| `ENR-EVAL-STOPPED` | An evaluation stopped before every model answered the whole set. | Read the detail, fix the cause and run the evaluation again; nothing is written. |

## events

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-EVENTS-ATTRIBUTE-INVALID` | An event attribute is not a scalar of at most 1024 bytes, so the row's event is not built. | Fix the row data or the attribute template. |
| `CLY-EVENTS-CONDITION-INVALID` | The events condition could not be evaluated on a row, so the row was skipped and counted; the cursor moves past it. | Fix the events condition or the row data. |
| `CLY-EVENTS-CURSOR-CONFLICT` | Another writer moved the event cursor during the publication; the next run repeats the events. | Retry the run; consumers ignore repeats by event_id. |
| `CLY-EVENTS-CURSOR-INVALID` | The event cursor is unreadable, or names a run that the commit history does not hold. | Inspect the pipeline's event cursor. |
| `CLY-EVENTS-CURSOR-POSITION-STALE` | The event cursor's position names a run, object or row that the commit history no longer matches, so nothing is published. | Remove the position from the cursor to publish the run again, or move run_id to the named run to skip its events. |
| `CLY-EVENTS-CURSOR-UNAVAILABLE` | The control store failed to read or write the event cursor, so the events are not published now. | Retry the run; the events stay pending until the cursor is readable. |
| `CLY-EVENTS-DECODE-FAILED` | A committed object could not be decoded into rows for its events. | Inspect the committed object and its schema. |
| `CLY-EVENTS-KEY-INVALID` | A row's event key is missing, empty, longer than 1024 bytes, or not a scalar. | Fix the key template or the row data. |
| `CLY-EVENTS-MESSAGE-TOO-LARGE` | One event is larger than a publish request can carry, so that row's event is skipped. | Shorten the attributes or the key of the row. |
| `CLY-EVENTS-OBJECT-TOO-LARGE` | A committed object is too large to read or decode within the publication's limits, so the publication stops at it and its events stay pending. | Reduce the rows per committed object; the cursor does not move, so no event is skipped. |
| `CLY-EVENTS-PUBLISH-CREDENTIALS` | No credential could be obtained to publish the events; they stay pending. | Check the runtime's credentials for publishing. |
| `CLY-EVENTS-PUBLISH-REJECTED` | The publish service refused the events; they stay pending. | Check the topic and the runtime's permission to publish. |
| `CLY-EVENTS-PUBLISH-RESPONSE-INVALID` | The publish service answered without the acknowledgement the request asked for; the events stay pending. | Check the topic, then retry the run. |
| `CLY-EVENTS-PUBLISH-TRANSPORT` | The publish request could not be sent or answered in time; the events stay pending. | Retry the run; the next run publishes the pending events. |
| `CLY-EVENTS-PUBLISH-UNAVAILABLE` | The publish service stayed throttled or unavailable through the retries; the events stay pending. | Retry the run; the next run publishes the pending events. |
| `CLY-EVENTS-READ-FAILED` | A committed object or the commit history could not be read back for its events. | Retry the run; the next run publishes the pending events. |
| `CLY-EVENTS-ROW-INVALID` | A row could not be read by the events templates, or has no version column, so the row was skipped and counted; the cursor moves past it. | Fix the events templates. |
| `CLY-EVENTS-SCHEMA-MISMATCH` | The columns of a committed object do not match the current schema of its stream, so its rows cannot be decoded. | Restore the schema the named run committed with, or move the event cursor past that run to skip its events. |
| `CLY-EVENTS-STREAM-REMOVED` | A pending run wrote a stream that the commit pointer no longer holds, so its events cannot be built. | Restore the stream to the pipeline, or move the event cursor past the named run to skip its events. |
| `CLY-EVENTS-TABLE-TOO-LARGE` | An append_deduped table holds more than 2,000,000 rows, so a run's new rows cannot be told from the others and have no event. | Read the table itself for what changed, or load it in append mode, where every row a run writes has an event. |

## execution

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-EXECUTION-ASYNC-JOB-IGNORED` | A response rule ignores an asynchronous job's request, so the job yields no data; the stop never reaches the caller. | Change the response rule so it does not ignore the request of the asynchronous job, or remove the rule for that request. |
| `CLY-EXECUTION-ASYNC-TOKEN-EXPIRED` | An asynchronous job outlives the token it started with, so the job is refused rather than sent unauthenticated. | Use a token that lives longer than the job, or shorten the job; the job is not sent unauthenticated. |
| `CLY-EXECUTION-BUDGET-GROUP-MISMATCH` | A run's budget_group members in this process declare other api_budget limits, so the run stops before its first request. | Give every source in the group the same api_budget limits, or name another group. |
| `CLY-EXECUTION-BUDGET-GROUP-WAIT-EXCEEDED` | A request would wait for its budget_group window or pause past 300 seconds or the run deadline, so the run stops before waiting. | Spread the group's runs out, raise the group's limit if the provider allows it, or give the runs a longer deadline_seconds. |
| `CLY-EXECUTION-CANCELLED` | The run stops because cancellation was requested, for example by Ctrl-C. | Run again when ready; the next run starts from the committed state. |
| `CLY-EXECUTION-CHECKPOINT-COMMIT` | A checkpoint cannot be published in the commit protocol, so the run ends as a commit failure. | Run clyote check pipeline <pipeline> to test the destination and its control store, then run again. |
| `CLY-EXECUTION-CHECKPOINT-NO-PROGRESS` | A checkpointed stream's partition limit is too small for its lookback, so its cursor cannot move. | Raise the stream's partition limit above its lookback, or lower the lookback, so that the cursor can move. |
| `CLY-EXECUTION-COLLISION` | Two values claim the same request field, secret, pin, or state, so the run refuses to merge them. | Rename or remove one of the values that claim the same request field, secret, pin or state. |
| `CLY-EXECUTION-CONCURRENCY` | A worker task panicked during a bounded concurrent run, so the run stops. | Run again; if it repeats, reduce the concurrency of the pipeline and keep the log lines of the failed run. |
| `CLY-EXECUTION-CONFIGURATION` | A source or pipeline field has a value Clyote does not accept, such as a wrong type, an out-of-range value, or a missing required option. | Fix the field the message names: give it the right type, a value in range, or the missing required option. |
| `CLY-EXECUTION-CURSOR-BEYOND-CEILING` | A record is dated after the cursor ceiling (the earlier of the window end and the run clock); incremental.beyond is fail, so the run stops. | Set incremental.end to the real end of the data, fix the source's date, or choose incremental.beyond: clamp or drop. |
| `CLY-EXECUTION-CURSOR-PATH-LIST` | The path of the next page's token asks a list of the response for a name, so no token can be read and the pages after the first would be lost. | In pagination.cursor_path, put the position of the item after the list ("0" is the first), as records_path does. |
| `CLY-EXECUTION-CURSOR-UNREADABLE` | A page, or the whole read, holds no readable cursor value and some in a form the stream does not read, so the run stops. | Add the form the source sends to incremental.read_formats, or name the right field in incremental.cursor_field; then run again. |
| `CLY-EXECUTION-DEADLINE` | The run's time limit ran out before its work finished, so the run stops. | Raise limits.deadline_seconds (a stage has its own in its limits), or narrow the work; the next run starts from the committed state. |
| `CLY-EXECUTION-DEDUP-BUFFER-EXCEEDED` | The in-memory dedup buffer is full: the rows of a deduplicating stream passed its budget (64 MiB at 512 MiB of instance memory) with no spill directory set. | Set CLYOTE_DEDUP_SPILL_DIR to an absolute writable directory on a mounted volume or disk, so the deduplicating merge spills to disk instead of memory. |
| `CLY-EXECUTION-DEDUP-SPILL-CAP-EXCEEDED` | The opt-in dedup spill files would pass their byte cap, so the run stops before publishing; the spill directory is removed. | Raise CLYOTE_DEDUP_SPILL_MAX_BYTES within the disk the spill directory has, or append and deduplicate in the warehouse. |
| `CLY-EXECUTION-DEDUP-SPILL-UNUSABLE` | The opt-in dedup spill directory is missing, relative, unwritable or full, or its byte cap is not a positive integer, so the run stops. | Set CLYOTE_DEDUP_SPILL_DIR to an absolute writable directory on a mounted volume or disk, and CLYOTE_DEDUP_SPILL_MAX_BYTES to a positive integer. |
| `CLY-EXECUTION-DOWNLOAD-ORIGIN-REFUSED` | An async job's download would send a credential to an origin the manifest or pipeline does not name, so it is refused. | Add the download origin to the pipeline's async_download_origins, if that origin is correct. |
| `CLY-EXECUTION-EGRESS-REFUSED` | The egress rules refused the host of a request: a private, loopback, link-local or local-name host that network.allow_hosts does not list, or a metadata one. | List the host in network.allow_hosts of the source if the run is meant to reach it. A cloud metadata address is never reached. |
| `CLY-EXECUTION-EMPTY-OVERWRITE-REJECTED` | The reject_empty_overwrite policy refused an overwrite in which a selected stream has no output records. | Give the stream output records, or set reject_empty_overwrite to false to allow the empty overwrite. |
| `CLY-EXECUTION-FULL-REFRESH-REQUIRED` | The durable commit path accepts only full_refresh streams, and the selected stream uses another sync mode. | Set the selected stream's sync_mode to full_refresh. |
| `CLY-EXECUTION-HTTP-CERTIFICATE` | The source's TLS certificate was refused (unknown issuer, expired, or for another host name), so the request is not retried. | Check that url_base names the certificate's host and that the certificate is valid. For a private CA, add its PEM file with network.extra_ca_file. |
| `CLY-EXECUTION-IDENTITY-HOST-REFUSED` | The login of this machine would have gone to a host that is not Google's or Azure's, not this machine and not in CLYOTE_IDENTITY_HOSTS. | If the host is yours, set CLYOTE_IDENTITY_HOSTS=host; else use a login of the document (auth password, sas or shared_key) or no endpoint. |
| `CLY-EXECUTION-INCOMPLETE-PAGINATION` | An IGNORE rule matched after pagination had started, leaving the read incomplete. | Review the source response and the manifest error handler before retrying. |
| `CLY-EXECUTION-INSECURE-HTTP-REFUSED` | A request used plain http:// for a host that network.insecure_http_hosts does not list, or a scheme other than http and https. It is not sent. | Use https://, or list the host in network.insecure_http_hosts. A URL that changes scheme or host at request time is refused the same way. |
| `CLY-EXECUTION-JWT-SIGNING` | The JWT signing key cannot sign with the declared algorithm, or the signed token cannot be sent. | Use an unencrypted PKCS#1 or PKCS#8 PEM private key for the declared algorithm. |
| `CLY-EXECUTION-LEASE` | The run's destination lease could not be renewed or has expired, so the run stops. | Run again; the next run starts from the committed state. If it repeats, check that the control store is reachable. |
| `CLY-EXECUTION-NEXT-PAGE-URL-REJECTED` | A next-page URL left the base URL origin, carried userinfo or a fragment, or changed a parameter the request sends. | The next-page URL must stay on the origin of base_url, with no userinfo or fragment, and give each parameter of the stream as it was sent. |
| `CLY-EXECUTION-OAUTH-TOKEN-ENDPOINT` | The OAuth token endpoint could not be reached or answered with a non-2xx status. | Check token_refresh_endpoint and the client credentials in secrets, and that the host is reachable, then run again. |
| `CLY-EXECUTION-OAUTH-TOKEN-MALFORMED` | The OAuth token response was not a JSON object, or its access token was not a usable string. | Check that the token endpoint answers with a JSON object whose access token is a string, and that token_refresh_endpoint names the right endpoint. |
| `CLY-EXECUTION-OAUTH-TOKEN-MISSING` | The OAuth token response carried no access token. | Check the grant and its scopes: the token endpoint answered without an access token. |
| `CLY-EXECUTION-PAGE-TOKEN-REPEATED` | A cursor pagination token repeated within one stream partition. | Fix the pagination setting: the source returned the same page token twice, so correct the token path or the stop condition. |
| `CLY-EXECUTION-PAGINATION-RESET-NO-PROGRESS` | A pagination reset would have read the same records again. | Set pagination.reset.after_records above the records of one window, or remove reset and the reset_pagination rule from the stream. |
| `CLY-EXECUTION-PAGINATION-RESET-REQUESTED` | A response rule chose RESET_PAGINATION, so the runner restarts the window's pagination instead of failing. | No step is needed unless it repeats; then review the response rule that chooses RESET_PAGINATION and the cursor window. |
| `CLY-EXECUTION-PROTOBUF-BODY` | A response body does not decode as the protobuf message that the stream's decoder names. | Check that the endpoint answers with a protobuf body of decoder.message (an error page or JSON does not decode) and that the descriptor matches the API. |
| `CLY-EXECUTION-PROTOBUF-BODY-TOO-LARGE` | A response body is larger than the response limit, so a protobuf decoder does not read it. | Raise limits.max_response_bytes in the pipeline if the body is expected, or ask the endpoint for less. A retry fails the same way. |
| `CLY-EXECUTION-PROTOBUF-DESCRIPTOR` | The descriptor of a protobuf decoder is empty, or is not a valid descriptor set (a file it imports may be missing from the set). | Build the descriptor with protoc --include_imports --descriptor_set_out from the proto files of the API, and name it in decoder.descriptor. |
| `CLY-EXECUTION-PROTOBUF-MESSAGE` | A protobuf decoder names a message that its descriptor does not define. | Set decoder.message to the full name (package.Message) of a message in the descriptor set. |
| `CLY-EXECUTION-REQUEST-WINDOW-SPLIT-AFTER-DELIVERY` | The source refused a request window after a page of it was delivered, and splitting it would deliver that page twice. | Narrow the request window with incremental.step in the manifest, or the pipeline start and end. A retry fails the same way. |
| `CLY-EXECUTION-REQUEST-WINDOW-SPLIT-NO-PROGRESS` | A request window could not be split within its configured bounds, so the request cannot make progress. | Raise the split limit of the window, or fix the response rule that splits it, so that the request can make progress. |
| `CLY-EXECUTION-REQUEST-WINDOW-SPLIT-REQUESTED` | A response rule chose SPLIT_REQUEST_WINDOW, so the runner queues the two halves of the request window. | No step is needed unless it repeats; then review the response rule that chooses SPLIT_REQUEST_WINDOW. |
| `CLY-EXECUTION-RESPONSE` | A source response does not parse in its declared format, or a cursor value in it does not parse. | Check that the source answers in its declared format, and that the cursor field holds a value of the declared type. |
| `CLY-EXECUTION-RESPONSE-IGNORED` | A response filter chose IGNORE, so the response yields no records and the stream moves on. | No step is needed if the rule is meant; otherwise change the response filter that chooses IGNORE. |
| `CLY-EXECUTION-SECRET` | A secret of the source or the destination is missing, or cannot be used where it is read. | Set the secret the Pipeline names, in its environment variable or secret entry, and use it only where it is read. |
| `CLY-EXECUTION-SESSION-LOGIN-ENDPOINT` | The session login endpoint could not be reached or answered with a non-2xx status. | Check the login URL and the credentials in secrets, and that the host is reachable, then run again. |
| `CLY-EXECUTION-SESSION-TOKEN-MALFORMED` | The session login response was not JSON, or its session token was not a usable string. | Check that the login endpoint answers with JSON whose session token is a string. |
| `CLY-EXECUTION-SESSION-TOKEN-MISSING` | The session login response carried no session token. | Check the login request and the credentials in secrets: the login answered without a session token. |
| `CLY-EXECUTION-SINGLE-STREAM-COMMIT-REQUIRED` | The durable commit path needs exactly one selected stream, and this run selected a different number. | Select exactly one stream in the pipeline, or split the streams across several pipelines, then run again. |
| `CLY-EXECUTION-SINK` | Writing a page to the destination sink, or reading a committed output object, failed, so the run stops. | Run clyote check pipeline <pipeline> to test the storage and permissions of the destination, then run again. |
| `CLY-EXECUTION-SOURCE-CURSOR-INVALID` | A committed source cursor is corrupt, of another schema version, or names a place the source no longer has (restored, or log dropped). The run refuses it. | Reset the stream with clyote reset state pipeline PIPELINE.STREAM. The next run reads the whole origin view: the destination must deduplicate. |
| `CLY-EXECUTION-SOURCE-JOB-CONTROL` | Durable async-source job state could not be read or fenced safely. | Run again once no other run holds the pipeline; docs/operations/async-source-jobs.md says how an interrupted job resumes. |
| `CLY-EXECUTION-SOURCE-OBJECT-INTEGRITY` | An origin object does not match the reference its committed pointer records, or its bytes do not decode, so nothing from it is emitted. | Check the origin's committed objects against its pointer; if the origin republished the view, run the origin again, then run this stream. |
| `CLY-EXECUTION-SOURCE-ORIGIN-MISMATCH` | The origin a view reads does not carry the _clyote_* control columns in its committed schema, so the run refuses before it emits a row. | Read an origin that a pipeline committed with the control columns. The cursor did not advance. |
| `CLY-EXECUTION-STREAM-EVENT-TOO-LARGE` | A streaming read met one event larger than the stream's max_event_bytes, and the event is never truncated or skipped. | Raise streaming.max_event_bytes in the manifest if the event is expected, or find why the source sends an event this large. A retry fails the same way. |
| `CLY-EXECUTION-STREAM-EVENT-TOO-MANY-RECORDS` | A streaming read met one event that holds more records than the run may read (limits.max_records), and the event is never split or skipped. | Raise limits.max_records in the pipeline so that one whole event fits, or make the source send fewer records per event. A retry fails the same way. |
| `CLY-EXECUTION-STREAM-GRPC-DESCRIPTOR` | A gRPC streaming read could not use its descriptor: it is invalid, the request does not fit the request message, or a response does not decode. | Build the descriptor with protoc --include_imports from the server's proto files, check the request's field names and types, and match the server's version. |
| `CLY-EXECUTION-STREAM-GRPC-METHOD` | A gRPC streaming read named a method that the descriptor does not define or that is not server-streaming, or the server does not offer it. | Check streaming.grpc.method (package.Service/Method) against the descriptor and against the server, and that the method is a server-streaming one. |
| `CLY-EXECUTION-STREAM-RECONNECTS-EXHAUSTED` | A streaming read could not reconnect to its source within streaming.reconnect.max_attempts failures in a row. | Check that the source is reachable and that it accepts the resumption position the stream sends. A later run starts again from the committed position. |
| `CLY-EXECUTION-TEMPLATE` | A template or expression in the source is outside the supported grammar, or reads a value its place does not allow. | Rewrite the template or expression in the supported grammar, and read only values its place allows. |
| `CLY-EXECUTION-TEMPLATE-UNSUPPORTED` | A template uses a name, function, filter, test, method or statement outside the engine's supported set, or reads config without naming a key. | Rewrite the template with the forms in docs/compatibility/template-engine-supported-set.md. |
| `CLY-EXECUTION-TEXT-ENCODING` | A page read with decoder: text is not text of its charset: that of Content-Type, else of its <meta> tag, else UTF-8. | Take the page out of the stream's list, or have the server name its charset in Content-Type. |
| `CLY-EXECUTION-TOKEN-POOL-EXHAUSTED` | Every credential of a token pool was refused with an authentication failure, so the run has none left to send with. | Replace the refused credentials and run again. |
| `CLY-EXECUTION-UNKNOWN` | A source operation failed and its error carries no registered code. | Read the log lines of the failed run for the step and the cause, and run clyote check pipeline NAME to test the source. |
| `CLY-EXECUTION-UNSAFE-REQUEST` | A request would carry a secret or an unsafe value where the source places it, so the request is refused. | Put the secret where the manifest allows, not in the URL. A header takes no line break and no character outside ASCII. |
| `CLY-EXECUTION-UNSUPPORTED` | A source or pipeline uses a feature that this build does not implement. | Remove the feature the message names from the source or pipeline, or use a build that implements it. |
| `CLY-EXECUTION-WAIT-EXCEEDS-BUDGET` | A backoff or API-budget wait does not fit the retry-delay budget or the time left before the run deadline. | Raise limits.max_retry_delay_seconds or limits.deadline_seconds, or run again after the rate limit of the source has reset. |
| `CLY-EXECUTION-WAIT-EXCEEDS-MAXIMUM` | A server-directed wait reached the strategy's max_waiting_time_in_seconds, so the run stops instead of waiting. | Raise max_waiting_time_in_seconds of the strategy, or run again after the wait the source asks for. |
| `CLY-EXECUTION-XML-NAME-COLLISION` | An xml decoder with namespaces: strip met two names that become equal once their prefixes are dropped (a:id and b:id), so it refuses the body. | Set namespaces: keep to read the names as written, or ask the endpoint for a response whose names differ without their prefixes. A retry fails the same way. |
| `deadline_invalid` | The time limit of the run is shorter than 20 seconds, so it did not start. | Set limits.deadline_seconds of the Pipeline to 20 or more. |
| `empty_overwrite_rejected` | A run that replaces data read no record for a selected stream, so nothing was changed. | Check the source and its filters. To allow an empty overwrite, set reject_empty_overwrite to false in the destination. |
| `enrich_invalid` | The enrich stage was refused before it started. | Run validate on the pipeline and fix the diagnostics of the stage. |
| `execution_failed` | The run failed while it ran. Its cause, events and run record name the component, the diagnostic and any HTTP status. | Fix what the diagnostic and the status name, then run again. |
| `transform_invalid` | The transform stage was refused before it started. | Run validate on the pipeline and fix the diagnostics of the stage. |

## export

| Code | Meaning | Action |
| --- | --- | --- |
| `export_decode_failed` | A committed object could not be decoded. | Check the committed format, schema and object integrity before retrying. |
| `export_object_corrupt` | A committed object failed integrity verification. | Inspect the storage directory or bucket for damaged or missing objects. |
| `export_output_exists` | An export target file already exists. | Choose an empty output directory or remove the existing file before retrying. |
| `export_output_failed` | The export output could not be written. | Check the output directory permissions, available disk space and standard output. |
| `export_output_path_invalid` | A stream name could not be mapped to a safe output folder. | Check the committed stream keys before exporting to a directory. |
| `export_schema_unavailable` | The committed schema document could not be read. | Check that the pipeline's committed schema exists and matches the destination. |
| `export_stream_unknown` | The requested stream is not present in the commit pointer. | Pass a name the error message lists, or run the command it gives. |

## extension

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-EXTENSION-FORBIDDEN` | A manifest may not name a Clyote extension class; only explicit import rules add one. | Remove the extension class from the manifest; only an explicit import rule may add one. |

## field

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-FIELD-INVALID` | A value has the wrong type or is out of range. | Fix the value at the reported pointer; the detail names what is expected. |
| `ENR-FIELD-REQUIRED` | A required field is missing. | Add the field at the reported pointer. |

## file

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-FILE-READ` | A document file could not be opened or read from its path. | Check that the file exists, that the path is right and that this process may read it. |

## files

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-FILES-COLUMN-DUPLICATE` | A files stream declares the same column name twice in its columns. | Name each declared column once; names are exact, so another letter case is another column. |
| `CLY-FILES-COLUMN-NAME-INVALID` | A files stream declares a column whose name is missing, empty, over 256 bytes or holds a control character. | Give each declared column a name of 1 to 256 bytes without control characters. |
| `CLY-FILES-COLUMN-TYPE-UNKNOWN` | A files stream declares a column whose type is missing or is not string, integer, number, boolean, timestamp, date or binary. | Set the column type to string, integer, number, boolean, timestamp, date or binary. |
| `CLY-FILES-COLUMNS-INVALID` | A files stream's columns is not a list of 1 to 1024 column objects, or a column's nullable is not true or false. | Declare columns as a list of 1 to 1024 objects, each with a name, a type and an optional nullable of true or false. |
| `CLY-FILES-CONFIG-INVALID` | The files block of a stream selection is malformed: unknown or missing field, value out of range, bad origin or content type, or contradictory limits. | Correct the files block to match schemas/clyote-pipeline.schema.json; each diagnostic path names the field. |
| `CLY-FILES-EXISTING-SIZE-MISMATCH` | An object already at a file's key has no recorded digest and is larger than max_file_bytes, so size_match cannot read it. | Raise max_file_bytes to hold the object, or set reuse_existing to any to adopt the object as stored. |
| `CLY-FILES-EXISTING-UNREADABLE` | The destination could not report, read, touch or record an object already at a file's key, so the run stops. | Check the destination's storage access and availability, then run again. The reason names the sink answer. |
| `CLY-FILES-FIELD-UNKNOWN` | The document of a files source has a field that the type does not accept. | Remove the field at the reported path; a document takes api_version, kind, format, optional delimiter/sheet, and streams. |
| `CLY-FILES-FILENAME-INVALID` | The file_uploader filename_extractor is missing, unreadable, reads a name besides record and config, reads no record field, or reads a secret key. | Write filename_extractor as a template over record.* and config.* that gives each record its own name. |
| `CLY-FILES-FORMAT-UNSUPPORTED` | A files source names an unsupported format, or none. | Set format to parquet, csv, json, jsonl, avro, orc, or xlsx. |
| `CLY-FILES-LIMITS-REQUIRED` | A selected stream whose manifest stream has a file_uploader has no files block in the pipeline, so its allowed origins and size caps are not explicit. | Add a files block with allowed_origins and the size caps to the stream selection, or deselect the stream. |
| `CLY-FILES-LIST-LIMIT` | A record's list of files is longer than max_files_per_run, so the run stops before it downloads any file of that page. The list is never shortened. | Raise max_files_per_run to hold the longest list, or point list_path at the field that holds the files. |
| `CLY-FILES-OBJECT-TOO-LARGE` | An object under a files stream's prefix is over the bytes, rows or memory one object may take, so the run stopped before it committed. | Raise limits.max_total_bytes or limits.max_records (at most 64 MiB and 1,000,000 rows an object), list fewer columns, or write smaller objects. |
| `CLY-FILES-OBJECT-UNREADABLE` | An object under a files stream's prefix does not decode in the stream's format, so the run stopped before it committed. | Remove or fix the named object, or give it a name that is not read: a last segment starting with _ or ., or another extension than the format's. |
| `CLY-FILES-PATH-CREDENTIALS` | A files stream path carries user information, a query or a fragment, where a credential or signature could be. | Write the path as <scheme>://<bucket>/<prefix>/ only; credentials come from the store's own chain, or from source.secrets of the pipeline for an az:// path. |
| `CLY-FILES-PATH-INVALID` | A files stream path is not a URI <scheme>://<bucket>/<prefix>/ with a valid bucket and a prefix that ends with /. | Write the path as <scheme>://<bucket>/<prefix>/ with a scheme of gs, s3 or az (or file:///dir/), ending with /, without empty, . or .. segments. |
| `CLY-FILES-PATH-OVERLAP` | Two files streams' paths overlap: one prefix starts the other in the same bucket, so an object would be read by both. | Give each stream a prefix of its own that no other stream's prefix starts. |
| `CLY-FILES-POOL-MEMORY` | The memory limit is smaller than what the downloads of every partition worker hold together, so the run is refused before its first request. | Lower partitions.concurrency, files.concurrency or files.upload_chunk_bytes, or raise the run's memory limit. |
| `CLY-FILES-PREFIX-TOO-LARGE` | A files stream's prefix lists more than 100,000 objects, or its consumed set no longer fits the cursor records, so the run read nothing. | Split the prefix into several streams, or move consumed objects out of it. |
| `CLY-FILES-SCHEMA-MISMATCH` | An object of a files stream does not fit: other columns or types, a null in a required one, a row longer than its header, or a column name twice. | Rewrite the named object so its rows and columns fit the header and the stream, or read it as a stream of its own; the cursor did not advance. |
| `CLY-FILES-SCHEME-UNSUPPORTED` | A files stream path names a store this build does not read: its scheme is not file, gs, s3 or az, or its feature (gcs, s3, azure) is not compiled in. | Use a file:///, gs://, s3:// or az:// path, and for the last three a build with the gcs, s3 or azure feature (docs/operations/build-features.md). |
| `CLY-FILES-SINK-UNAVAILABLE` | The destination could not open a file sink for a download worker, so the run stops before it lands a file. | Check the destination's storage client and credentials, then run again. |
| `CLY-FILES-SOURCE-INVALID` | The manifest is not a files manifest. | Set kind to files at the top level of the manifest. |
| `CLY-FILES-STORE-CONFIG-INVALID` | A files stream has an az:// path, but the pipeline's source config names no storage account (an az:// path names the container only). | Add account (the storage account of the container) to the source config; for auth shared_key or sas, also name the key or signature in source.secrets.secret. |
| `CLY-FILES-STREAM-DUPLICATE` | A files source declares the same stream name twice. | Name each stream once. |
| `CLY-FILES-STREAM-INVALID` | A files stream is not an object with a valid name, or its primary_key is not 1 to 16 distinct column names. | Give each stream a name of 1 to 512 characters, a path, and optionally a primary_key list of distinct columns. |
| `CLY-FILES-STREAMS-INVALID` | A files source declares no stream, or more than 256. | Declare between 1 and 256 streams. |
| `CLY-FILES-UNSUPPORTED-DESTINATION` | A stream declares files, but the destination cannot land raw files (files_unsupported_destination). Only gcs and local without an Iceberg table can. | Remove the files block, or use a gcs or local destination without an Iceberg table. |
| `CLY-FILES-UPLOADER-INVALID` | The file_uploader is outside the supported subset: not a GET to the download target or a record template, or has a body, extractor, other auth or unknown field. | Rewrite the file_uploader inside the supported subset described in the diagnostic path. |
| `CLY-FILES-UPLOADER-MISSING` | A stream declares files, but its manifest stream has no file_uploader to say how to fetch the file. | Add a file_uploader to the manifest stream, or remove the files block. |
| `CLY-FILES-WRITE-FAILED` | The destination could not write a new file at its key, or did not finish the write, so the run stops. | Read the reason in the failed run event and follow docs/operations/run-status-and-logs.md, then run again. No partial object is visible. |
| `origin_refused` | A file address is on a host the Pipeline does not allow. | Allow the host in the manifest, or leave the file out. |
| `sink_invalid` | The destination of the files refused what was given. | Check the path and name of the files. |
| `sink_unavailable` | The destination of the files did not answer. | Check that it is reachable, then run again. |

## flat-parts

| Code | Meaning | Action |
| --- | --- | --- |
| `closed_before_invalid` | The flat-parts compaction cutoff date is invalid. | Pass a valid calendar date as YYYY-MM-DD. |
| `compaction_busy` | Another operation holds the compaction lease. | Wait for the active compaction to finish before retrying. |
| `day_too_large` | A day exceeded the compaction byte limit. | Review the day's size and increase the compaction byte limit if appropriate. |
| `layout_not_flat_parts` | The destination does not use the flat-parts layout. | Select a GCS pipeline configured for flat-parts publication. |
| `max_day_bytes_invalid` | The compaction byte limit is invalid. | Pass a positive --max-day-bytes value. |
| `merge_failed` | Compaction could not produce the merged Parquet file. | Check the input parts and available temporary storage before retrying. |
| `name_taken` | An existing object occupies the compaction output name. | Inspect the existing object and resolve the name conflict before retrying. |
| `output_not_stored` | The merged Parquet output could not be verified in storage. | Check output storage permissions and availability before retrying. |
| `publication_changed` | The publication changed during compaction. | Retry against the current publication. |
| `publication_pending` | Flat-parts publication is pending. | Complete publication before retrying compaction. |
| `published_name_taken` | A flat-parts folder holds a file in the way: a name holds other bytes, or a stream with no publication record finds parts there. | Check that no other Pipeline writes there, then move the folder away and run again. Nothing in it is replaced or deleted. |
| `rows_mismatch` | The merged Parquet output has an unexpected number of rows. | Check the input files and merged output integrity before retrying. |
| `schema_mismatch` | The Parquet parts have incompatible schemas. | Compact compatible parts after resolving the schema mismatch. |
| `unreadable_parquet` | A Parquet part could not be read. | Check the input object's integrity and access. |

## from

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-FROM-CYCLE` | Operations read each other's results in a cycle. | Break the cycle: an operation reads the audio, an input column or an operation that does not read it back. |
| `ENR-FROM-INVALID` | The from value is not allowed for this kind of operation. | A transcription reads the audio; a summary reads text; use audio, an operation name or input.<column> as the kind allows. |
| `ENR-FROM-NOT-TEXT` | from names an operation whose result is not text. | Read a transcription or a summary. |
| `ENR-FROM-REQUIRED` | An operation needs a from value because the output has no single transcription to default to. | Set from to an operation name or input.<column>. |
| `ENR-FROM-UNKNOWN-INPUT` | from names an input column that the input stream does not have. | Use a column of the input stream. |
| `ENR-FROM-UNKNOWN-OPERATION` | from names an operation that the output does not have. | Use the name of an operation of the same output. |

## gc

| Code | Meaning | Action |
| --- | --- | --- |
| `files_not_configured` | File collection was requested for a pipeline without file configuration. | Select a pipeline that configures file storage or omit file collection. |
| `gc_files_not_under_path` | Committed rows name files and none of them is under the destination path, so no file was deleted. | Point the destination at the folder or prefix that holds those files, and check raw_path. |
| `gc_object_limit_exceeded` | The garbage collection inventory exceeded its object limit. | Narrow the collection scope or raise the object limit before retrying. |
| `gc_scope_invalid` | The garbage collection scope is invalid. | Specify a valid pipeline and control store scope. |
| `gc_unavailable` | Garbage collection could not access the configured storage. | Check the storage configuration and credentials. |

## google

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-GOOGLE-SHEETS-INVALID` | A Google Sheets source or pipeline breaks a rule on its sheets, columns, selections or config. | Correct the field at the reported path so it meets the limit its message states. |

## grpc

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-GRPC-DESCRIPTOR-OUTSIDE-BUNDLE` | The descriptor file of a gRPC stream is outside the directory of the manifest. | Put the compiled descriptor set inside the manifest's folder and name it with a relative path. |
| `CLY-GRPC-DESCRIPTOR-READ` | The descriptor file of a gRPC stream could not be read, or is empty. | Check that streaming.grpc.descriptor_file names an existing, non-empty file next to the manifest. |
| `CLY-GRPC-DESCRIPTOR-TOO-LARGE` | The descriptor file of a gRPC stream is larger than 4 MiB. | Build the descriptor set from the proto files the method needs, not from the whole API. |

## history

| Code | Meaning | Action |
| --- | --- | --- |
| `collection_unsupported` | The control store does not support history collection. | Use a control store with history collection support. |
| `history_deadline_exceeded` | Reading history exceeded the operation deadline. | Narrow the history query or increase its timeout. |
| `history_scope_invalid` | The history query has an invalid scope or mode. | Check the pipeline, control location and history flags. |
| `history_unavailable` | The requested history could not be read. | Check the control store location and access. |
| `run_index_unavailable` | The run index is unavailable. | Check index storage access and retry. |

## iceberg

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-ICEBERG-PUBLICATION-CATALOG` | The Iceberg catalog refused or failed a publication request, so the snapshot did not move. | Check the catalog address, the credentials and the warehouse, then run again; the snapshot did not move. |
| `CLY-ICEBERG-PUBLICATION-FORMAT-VERSION` | The Iceberg table is not format version 2, so the publication writes nothing. | Create the Iceberg table as format version 2, or write to a new table, then run again. |
| `CLY-ICEBERG-PUBLICATION-INVALID` | The publication does not fit the Iceberg destination contract, so it writes nothing. | Check destination.config against the Iceberg destination: catalog, namespace, table, format and write mode. |
| `CLY-ICEBERG-PUBLICATION-LOCATION-BUCKET` | The Iceberg table lies in another bucket than the destination, so the publication refuses it before writing anything. | Use a table whose location is in the bucket of the destination, or point the destination at the bucket of the table. |
| `CLY-ICEBERG-PUBLICATION-SCHEMA-CHANGE` | The publication removes, renames, reorders or retypes a column the table holds, or makes a required column optional. | Only add columns to the schema, or publish to a new table. |
| `CLY-ICEBERG-PUBLICATION-STALE` | The catalog holds a different snapshot than the publication expected, so it is refused and not merged. | Run again; the next publication reads the snapshot the catalog holds now. |
| `CLY-ICEBERG-PUBLICATION-STORAGE` | The publication could not write its metadata objects to the table storage. | Check that the storage of the table accepts writes with the credentials of the destination, then run again. |
| `CLY-ICEBERG-PUBLICATION-VIEW-MISMATCH` | The catalog already holds this origin generation with another view, so the publication is refused. | Check that the table is the one this pipeline published before; publish a different view to a new table. |
| `iceberg_catalog` | The Iceberg catalog of the destination could not be opened. | Check the catalog config, its secrets and its address, then run again. |

## inline

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-INLINE-SECRET` | Credential-like values must be supplied by reference in secrets, not embedded in a document. | Give the credential with --source-secret or --destination-secret, or keep it in secrets, and never write its value in the document. |

## input

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-INPUT-INVALID` | An input row has no value for a primary key column of the output, so its output row could not be deduplicated. | Fix the origin rows, or name a primary key that every input row has. |
| `ENR-INPUT-NOT-ALLOWED` | An operation reads an input column that enrich.<stage>.allow_input does not list. | Add the whole column to allow_input, or read another column. |
| `ENR-INPUT-SCHEMA-UNDECLARED` | The input columns are not declared offline, so name collisions and unknown properties were not checked against them. | Declare the input columns in the files source, or accept that a run finds the rest. |

## inspect

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-INSPECT-DOCUMENT-UNKNOWN` | show was given a file that is no Pipeline, manifest, destination or run record; nothing of it is printed. | Name one of those files. A file that holds secrets, such as .env or a key file, is never shown. |
| `CLY-INSPECT-PARSE-FAILED` | The inspect command could not parse the input document. | Correct the YAML or JSON syntax. The message does not quote the document, because it can hold a credential. |
| `CLY-INSPECT-READ-FAILED` | The inspect command could not read the input file. | Check that the file path exists and that you have permission to read it. |

## interval

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-INTERVAL-SECONDS-INVALID` | interval_seconds must be an integer >= 1 dividing the schedule's uniform period with at most 60 runs per request. | Set interval_seconds to a divisor of the schedule's period that leaves at most 60 runs per request (for * * * * *: 1, 2, 3, 4, 5, 6, 10, 12, 15, 20, 30, or 60). |

## item

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-ITEM-LIMIT` | The captured input window has more rows than enrich.<stage>.limits.max_items_per_run permits. | Use a smaller input window or raise the limit for the instance. |

## kafka

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-KAFKA-DESTINATION-INVALID` | The destination block of a Kafka destination is invalid. | Provide bootstrap_servers and topic, and valid optional settings, in destination.config; a login needs TLS unless every broker is on this machine. |

## label

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-LABEL-INVALID` | A label identifier is other, or appears twice. | Give each label a unique identifier; other is reserved for items that fit no label. |

## log

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-LOG-LEVEL-INVALID` | The --log-level flag or the binary's LOG_LEVEL variable names no level, so the binary stops before any other effect with exit code 2. | Pass error, warn, info or debug, or unset CLYOTE_LOG_LEVEL (CLYOTE_TRANSFORM_LOG_LEVEL for transform stages, CLYOTE_ENRICH_LOG_LEVEL for enrich). |

## maintenance

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-MAINTENANCE-INVALID` | The maintenance block holds an unknown field, a value out of range, or a min_age_seconds below its floor. | Use interval_seconds 300 to 86400, time_budget_seconds 10 to 3600 below the interval, and min_age_seconds of at least 1800 and 2 x (90 + run deadline). |

## manifest

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-MANIFEST-BUDGET-EXCEEDED` | Conditional streams exceed the bounded stream expansion limit. | Reduce the conditional streams so that the manifest expands to fewer streams than the bounded limit. |
| `CLY-MANIFEST-CLYOTE-TOO-OLD` | The manifest's min_clyote names a newer Clyote than this one. | Install the Clyote version that min_clyote names, or a newer one. |
| `CLY-MANIFEST-COMPONENT-UNSUPPORTED` | The manifest uses a component, field or template outside the subset Clyote runs. | Remove or replace the element at the reported path. |
| `CLY-MANIFEST-CONFIG-SCHEMA-INVALID` | The config schema of the manifest or of the source type is absent from its place, malformed or unsupported. | Declare a valid config_schema in the manifest, or fix the one the message names. |
| `CLY-MANIFEST-CONFIG-SCHEMA-MISSING` | The manifest or the registered source type does not declare a config schema. | Declare config_schema in the manifest. |
| `CLY-MANIFEST-CONFIG-SCHEMA-OPEN` | An object in a manifest's config_schema does not set additionalProperties: false, so a mistyped value name would be ignored. | Set additionalProperties: false on the object the pointer names. |
| `CLY-MANIFEST-CONFIG-UNDECLARED` | A template of a manifest reads a config value that its config_schema does not declare. | Declare the value under properties in config_schema, or remove the read. |
| `CLY-MANIFEST-CREATE-AUTH-INVALID` | create source refused the authentication flags: an api_key needs one header or one query parameter, and another type takes neither. | Give --auth api_key with --auth-header or --auth-param, and a valid name. |
| `CLY-MANIFEST-CREATE-BASE-URL-INVALID` | create source refused --url: it must be https://HOST[:PORT][/PATH] with no user information, query, fragment or template. | Give an https:// URL without credentials, query or fragment. |
| `CLY-MANIFEST-CREATE-DOCUMENTATION-INVALID` | create source refused a --documentation reference: not an https:// URL free of user information, query and fragment, nor a relative path. | Give an https:// URL without user information, query or fragment (a signed link can carry a credential there), or a relative path below the working directory. |
| `CLY-MANIFEST-CREATE-FILE-EXISTS` | create source did not write: the file exists, is not a regular file, or was created by another process while the manifest was being written. | Choose another name or --out file, or pass --force to replace an existing file. |
| `CLY-MANIFEST-CREATE-ID-INVALID` | create source refused NAME: it is not a lowercase letter, then lowercase letters, digits, hyphens or underscores, at most 64. | Give an id of that form. |
| `CLY-MANIFEST-CREATE-REQUEST-INVALID` | create source refused a query parameter or a header: a bad name, a value that is not literal text, a repeated name, or a header Clyote sets itself. | Give --param KEY=VALUE and --header NAME=VALUE once for each name, with literal values. |
| `CLY-MANIFEST-CREATE-STREAM-INVALID` | create source refused a stream flag: a bad name, path, records path or key, a repeated or unknown stream, or several streams where one is meant. | Fix the flag the message names; --stream is NAME=PATH with a path below the base URL, or NAME alone with an OpenAPI document as --from. |
| `CLY-MANIFEST-DETECT-GET-ONLY` | Pagination detection only inspects GET stream endpoints. | Select a GET stream, or configure pagination manually in the manifest. |
| `CLY-MANIFEST-DETECT-LIMIT` | A sampled HTTP response for pagination detection exceeded the byte limit. | Use a smaller sample or adjust the pagination response size. |
| `CLY-MANIFEST-DETECT-NO-RESPONSE` | Pagination detection received no HTTP response or sample payload to inspect. | Pass a sample response file or ensure the endpoint returns a JSON response. |
| `CLY-MANIFEST-DETECT-NON-JSON` | Pagination detection received a non-JSON response payload. | Provide a JSON response body for pagination detection. |
| `CLY-MANIFEST-DYNAMIC-RESOLUTION-FAILED` | HTTP dynamic stream resolution failed within the configured bounds. | Check that the URL that resolves the streams answers within the configured bounds, then run again. |
| `CLY-MANIFEST-DYNAMIC-RESOLUTION-REQUIRES-PORTS` | HTTP dynamic streams require the port-aware source loader. | Use a command that loads the source with its ports, such as clyote run pipeline, or declare the streams in the manifest. |
| `CLY-MANIFEST-DYNAMIC-STREAM-INVALID` | Resolved dynamic streams require a non-empty name. | Make the resolver return a non-empty name for every dynamic stream. |
| `CLY-MANIFEST-EDIT-REFUSED` | The manifest has comments and cannot be added to line by line, for example in flow style, so the file was left as it was. | Give --out FILE for a rewritten copy, or write the stream in block style and run it again. |
| `CLY-MANIFEST-ID-AMBIGUOUS` | A new manifest, or one under a source type's id with another kind, has the id of a source type of this program. | Choose another id. Under the id of a source type, keep the kind of that type. |
| `CLY-MANIFEST-INFER-LIMIT` | The sample payload for schema inference exceeded the configured size or record limit. | Reduce the sample payload size or split the sample. |
| `CLY-MANIFEST-INFER-NO-RECORDS` | Schema inference found no JSON object records at the stream record selector. | Check the stream record selector or provide a sample containing at least one object record. |
| `CLY-MANIFEST-INVALID` | The manifest cannot be parsed, does not match its schema, or has inconsistent fields. | Correct the field identified by the diagnostic. |
| `CLY-MANIFEST-LOADING-UNSUPPORTED` | Registered source type does not support its own source-document format. | Use a source type that reads its own source-document format, or select another source type. |
| `CLY-MANIFEST-NOT-FOUND` | No manifest has the id a Pipeline names. | Check the id with `clyote list sources` for a source, or `clyote list destinations` for a destination. |
| `CLY-MANIFEST-PLAN-INVALID` | Source type returned an invalid compiled plan. | Use a build of the source type that returns a valid plan; keep the log of the failure. |
| `CLY-MANIFEST-PLAN-TOO-LARGE` | Source type execution plan exceeds the 1 MiB limit. | Select fewer streams or simplify the manifest so that the execution plan fits the 1 MiB limit. |
| `CLY-MANIFEST-REFERENCE-INVALID` | Local reference is missing, cyclic, or exceeds graph limits. | Fix the local reference at the reported path: it must exist, must not form a cycle and must stay within the graph limits. |
| `CLY-MANIFEST-SELECTION-INVALID` | Pipeline must select at least one supported source stream. | Select at least one stream that the source supports. |
| `CLY-MANIFEST-SERIALIZE-FAILED` | The updated manifest could not be serialized to YAML. | Ensure all inferred schema values are valid YAML/JSON data. |
| `CLY-MANIFEST-STREAM-AMBIGUOUS` | The stream name is declared in several namespaces of the manifest. | Name the stream as NAMESPACE/NAME. |
| `CLY-MANIFEST-STREAM-CUSTOM-UNSUPPORTED` | A selected stream depends on a Custom component of the manifest (a custom Python class), which Clyote does not run. The other streams of the manifest still run. | Select only streams the manifest does not mark Custom. `clyote validate` lists the ignored streams and the Custom class each one reaches. |
| `CLY-MANIFEST-STREAM-DECLARED` | detect pagination or detect schema was given --stream for a stream that already declares what it would write, so nothing was written. | Give --force to replace what the stream declares, or leave --stream out to complete the others. |
| `CLY-MANIFEST-STREAM-DUPLICATE` | Manifest contains a duplicate stream identity. | Remove or rename one of the streams that share an identity. |
| `CLY-MANIFEST-STREAM-INVALID` | Source stream identity is invalid. | Give the stream a valid name and namespace. |
| `CLY-MANIFEST-STREAM-METADATA-INVALID` | Source stream mode, cursor, or primary-key metadata is invalid. | Fix the sync mode, cursor field or primary key of the stream that the message names. |
| `CLY-MANIFEST-STREAM-NOT-FOUND` | The requested stream name was not found in the manifest. | Pass a stream name that exists in the manifest streams list. |
| `CLY-MANIFEST-STREAM-SCHEMA-INVALID` | Source stream schema must be a self-contained JSON Schema object. | Make the stream schema a self-contained JSON Schema object. |
| `CLY-MANIFEST-STREAM-SCHEMA-TOO-LARGE` | The stream schemas of the source exceed the 16 MiB limit of a run plan. | Drop unused stream schemas or select fewer streams so that the schemas fit within 16 MiB. |
| `CLY-MANIFEST-STREAM-UNSUPPORTED` | A selected stream fails a validation pass or does not compile, so Clyote does not run it. The other streams of the manifest still run. | Select only streams the manifest does not mark ignored. `clyote validate` lists the ignored streams with the cause and the diagnostic code each one fails with. |
| `CLY-MANIFEST-STREAMS-INVALID` | Manifest must define between 1 and 10000 streams. | Declare between 1 and 10000 streams in the manifest. |
| `CLY-MANIFEST-UNSUPPORTED` | The manifest requests behavior the compiler cannot preserve. | Use a supported manifest strategy or setting. |
| `CLY-MANIFEST-WRITE-FAILED` | The updated manifest could not be written to the output path. | Check that the output path directory exists and is writable. |

## mapping

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-MAPPING-INCOMPATIBLE` | A mapped value does not fit its destination column's type or constraints, so the record fails. | Change the destination column to a type that holds the value, or correct the source value; the message names the column. |
| `CLY-MAPPING-METADATA-COLLISION` | A source record already has a field named like one of Clyote's metadata columns. | Rename the source field that has the name of a Clyote metadata column; the message names it. |
| `CLY-MAPPING-METADATA-INVALID` | The record's run context or source metadata is invalid, so its metadata cannot be written. | Run again; if it repeats, check the record metadata and the run context of the pipeline for a value outside its allowed form. |
| `CLY-MAPPING-PAYLOAD-COLLISION` | A source record already has a _clyote_record_json field, which Clyote reserves for unmapped fields. | Rename the source field called _clyote_record_json; Clyote reserves that name for unmapped fields. |
| `CLY-MAPPING-PAYLOAD-INVALID` | Unmapped fields or a JSON-encoded field of a record cannot be serialized as lossless JSON. | Check that unmapped and JSON-encoded fields hold values JSON can carry without loss, such as finite numbers. |
| `CLY-MAPPING-RECORD-INVALID` | A source record is not a JSON object, so it cannot be mapped. | Check that the source returns each record as a JSON object, and fix the record path in the manifest. |
| `CLY-MAPPING-REQUIRED` | A source record lacks a field that the mapping marks as required. | Make the source return the required field, or remove it from the required list of the mapping. |

## mcp

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-MCP-ALLOW-LIST-INVALID` | An --allow-pipeline of clyote mcp is not a path inside the working directory, or an --allow-destination-location is empty. | Give --allow-pipeline a path from the working directory, and --allow-destination-location a bucket, a directory or a host and schema. |
| `CLY-MCP-ARGUMENT-INVALID` | A tool, `install` or `remove` of clyote mcp was given an argument that is unknown, missing, of the wrong type, out of range, or that names no file. | Correct the argument that the path names, as the message says and the input schema declares. For `install` and `remove`: `clyote mcp help install`. |
| `CLY-MCP-AUDIO-REFUSED` | A clyote mcp run with enrich was given a pipeline with an `audio` block, which lets the enrich stage read audio files that its rows name. | Remove the `audio` block; run a pipeline that reads audio files yourself, with clyote run pipeline --with-enrich. |
| `CLY-MCP-AUDIT-LOG-EXPOSED` | The --audit-log file of clyote mcp is where a tool could reach it: inside the working directory or an allow-listed path, or named as a tool argument. | Give --audit-log a path outside the working directory and outside every --allow-destination-location, in a directory only the operator can change. |
| `CLY-MCP-AUDIT-LOG-FAILED` | clyote mcp could not append a line to its audit log, so it refuses every tool with an effect until it is started again. | Free the disk or fix the permissions of the file given to --audit-log, then restart clyote mcp. |
| `CLY-MCP-AUDIT-LOG-REQUIRED` | clyote mcp was started with --allow-effects and no --audit-log, so it would run calls that change something without recording them. | Start clyote mcp with --audit-log FILE, in a directory only the operator can change, or without --allow-effects. |
| `CLY-MCP-AUDIT-LOG-UNWRITABLE` | The file given to --audit-log of clyote mcp cannot be opened for append. | Give a path in a directory that exists and that the server may write. |
| `CLY-MCP-CLIENT-COMMAND-FAILED` | The command of a client that `clyote mcp install` or `remove` ran did not succeed. | Run the command the message shows in a terminal, fix what the client reports, then try again. |
| `CLY-MCP-CLIENT-CONFIG-UNEDITABLE` | A configuration or agent file of a client cannot be read, edited or written, or a project's file leads outside the project. | Fix or remove what the message names, or add the entry by hand with what `clyote mcp install <client> --plan` shows. |
| `CLY-MCP-CLIENT-NOT-FOUND` | `clyote mcp install` did not find the client on this machine, so it wrote nothing. | Install the client and put its command on PATH, or copy the configuration the message shows. |
| `CLY-MCP-CLYOTE-UNAVAILABLE` | clyote mcp found no clyote to run commands with, or the one it found did not start or reported another version. | Unset CLYOTE_BIN or set it to a clyote of the same release; a server built alone needs a clyote beside it. |
| `CLY-MCP-COMMAND-FAILED` | A mirrored command failed without reporting a registered diagnostic. | Read the command output and messages in the result. |
| `CLY-MCP-COMPANION-UNAVAILABLE` | A tool of clyote mcp needs the transform, enrich or ops commands, and none that it can use was found. | Use a clyote with that command built in, or set CLYOTE_TRANSFORM_BIN, CLYOTE_ENRICH_BIN or CLYOTE_OPS_BIN to its absolute path. |
| `CLY-MCP-CONFIRM-REQUIRED` | A tool of clyote mcp that takes a typed confirmation was called without `confirm`, or with a text other than the one it expects. | Send `confirm` as <pipeline id>:<effect>[:<stream>], for example orders:state_reset:items. The refusal names the text it expects. A boolean is never accepted. |
| `CLY-MCP-DESTINATION-TYPE-REFUSED` | A destination type the tool does not take: query, export take local, gcs, s3, azure_blob, duckdb, postgres; status also bigquery; stage tools gcs, local. | Give a pipeline whose destination has a type the tool takes, or run the command yourself for another type. |
| `CLY-MCP-DESTRUCTIVE-LIMIT` | clyote mcp has run as many calls of tools that delete or reset as --max-destructive-calls allows, so it refuses the rest. | A person restarts clyote mcp, or raises --max-destructive-calls, once the calls so far are reviewed. |
| `CLY-MCP-DOCUMENT-CHANGED` | A document or a link of a call to clyote mcp changed between the check of the call and the start of its command, so the call was refused. | Send the call again once nothing changes the files in the working directory. |
| `CLY-MCP-EFFECTS-DISABLED` | A tool of clyote mcp that has an effect was called on a server that offers only the tools that read and validate. | A person restarts clyote mcp with --allow-effects to offer the tools that write. |
| `CLY-MCP-ENDPOINT-REFUSED` | A call of clyote mcp was given a pipeline whose vertex stage names an endpoint outside Google's Vertex origin, without allow_custom_endpoint. | Name a Vertex origin, such as https://us-central1-aiplatform.googleapis.com, or set allow_custom_endpoint and CLYOTE_IDENTITY_HOSTS for yours. |
| `CLY-MCP-INSTALL-CONFLICT` | An entry of the same name in the client's configuration differs from the one `clyote mcp install` would write, or is not this server. | Compare the two commands in the message; add --force to replace the entry, or choose another --name. |
| `CLY-MCP-NOT-ALLOWED` | A Pipeline or destination that is not on the server's lists, or a call that reads that may not be given a secret or a place the document names. | Start clyote mcp with what the message names, or use a Pipeline or a destination the operator listed. |
| `CLY-MCP-PATH-OUTSIDE-WORKDIR` | A path given to a tool, or a file a pipeline names (a linked document, a companion's file or a CA file), leaves the working directory of the server. | Keep the documents inside the directory given to --workdir and name them by a path inside it. |
| `CLY-MCP-SECRET-UNMASKABLE` | A variable named with --secret-env holds a value shorter than 6 bytes or one that is not UTF-8, which cannot be masked. | Give a longer value, of at least 6 bytes of UTF-8. --pass-env hands a value over unmasked: it is only for a variable that holds no secret. |
| `CLY-MCP-SOURCE-TYPE-REFUSED` | A clyote mcp tool was given a source type it does not read: tools that read a source take only api; tools for stages take view, files and derived. | Give a pipeline whose source has a type the tool takes, or run the clyote command yourself for another type. |
| `CLY-MCP-STAGE-SAMPLE-FAILED` | The sample tool of clyote mcp failed on a stage whose program named no code of its own. | Read `messages`, fix the stage's SQL or schema, then call validate and sample again. |
| `CLY-MCP-WORKDIR-INVALID` | The working directory of clyote mcp is not a directory, is the home directory or `/`, or was not named although --allow-effects was given. | Give --workdir a project directory, or start clyote mcp in one. |

## model

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-MODEL-AUTH-FAILED` | The model refused the credentials (401 or 403), so the run stopped and committed nothing. | Check model.api_key_secret, or grant the caller the Vertex AI user role in the project, then run again. |
| `ENR-MODEL-NOT-FOUND` | The server has no model of this name (404), so the run stopped and committed nothing. | Fix enrich.<stage>.model.name or model.endpoint; with Ollama, `ollama pull <name>`. Then run again. |
| `ENR-MODEL-REQUEST-REFUSED` | The server refuses the model or a field every request holds (400), so the run stopped and committed nothing. | Use a chat model that takes a JSON schema, then run again. |
| `ENR-MODEL-UNREACHABLE` | Nothing answers at the model's address, so the stage stopped and committed nothing. | Start the model server (with Ollama: ollama serve) or check model.endpoint, then run again. |

## mssql

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-MSSQL-AUTH-INVALID` | The SQL Server source must configure either username with secrets.password or secrets.access_token. | Supply username and source.secrets.password, or supply source.secrets.access_token without username. |
| `CLY-MSSQL-CONFIG-INVALID` | The SQL Server source pipeline has a missing or invalid config object. | Provide host and database in source.config. |
| `CLY-MSSQL-CURSOR-INVALID` | A SQL Server source stream cursor_field is not a safe SQL column identifier. | Set cursor_field to a valid column name. |
| `CLY-MSSQL-CURSOR-KIND-INVALID` | A SQL Server source stream cursor_kind is neither incrementing nor datetime, or is set without cursor_field. | Use cursor_kind: incrementing or datetime together with cursor_field. |
| `CLY-MSSQL-DESTINATION-CONTROL-STATE-INVALID` | The control table, the lease or the run record does not match this run, or a foreign table has the control table's name. Nothing of the run was published. | Run again. If it repeats, see clyote_control_objects in the target schema and the delivery guarantees. |
| `CLY-MSSQL-DESTINATION-DATABASE-FAILED` | SQL Server refused, or the connection lost, a statement of the run; the step names which. Nothing of the run was published. | Check the server, the account privileges and the network, then run again. |
| `CLY-MSSQL-DESTINATION-INVALID` | The destination block or the schema of a SQL Server destination is invalid. | Fix destination.config or the schema the message names; clyote show destination mssql lists the values this destination takes. |
| `CLY-MSSQL-DESTINATION-KEY-CONFLICT` | The table was built for another key policy (keyed or not, other key fields, or another cursor), and a table is never rebuilt in place. | Use another table_prefix, or drop the table yourself, or return to the earlier write mode and keys. |
| `CLY-MSSQL-DESTINATION-MISMATCH` | SQL Server destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |
| `CLY-MSSQL-DESTINATION-TABLE-NAME-CONFLICT` | A stream table would have the name of the control table, the owner table or another stream table. | Change table_prefix, or rename one of the streams. |
| `CLY-MSSQL-DESTINATION-TABLE-NAME-INVALID` | A stream table name is not a safe identifier or is over 128 characters. | Shorten table_prefix or the stream name. |
| `CLY-MSSQL-DESTINATION-TABLE-NOT-OWNED` | A table of that name exists that this pipeline and stream did not create, so it is neither written nor dropped. | Use another table_prefix, schema or database, or remove the table yourself. |
| `CLY-MSSQL-DESTINATION-TYPE-CONFLICT` | A column of the table has a different type than the record schema declares, or the schema dropped a column; the destination never converts or drops a column. | Restore the earlier schema, or migrate the column yourself. |
| `CLY-MSSQL-DESTINATION-VALUE-REFUSED` | A record holds a value its column cannot take, such as a date that does not exist, a decimal that would lose digits, or a record that is not an object. | Correct the value at the source, or declare the field with a type that holds it. |
| `CLY-MSSQL-IDENTIFIER-INVALID` | A SQL Server schema, table, or stream name is not a safe SQL identifier. | Start each name with a letter or underscore and use only letters, digits, and underscores. |
| `CLY-MSSQL-PRIMARY-KEY-INVALID` | A SQL Server source stream primary_key is not a non-empty list of safe column names. | Set primary_key to a non-empty array of simple column names. |
| `CLY-MSSQL-SCHEMA-INVALID` | A SQL Server source stream json_schema is not a JSON Schema object. | Set json_schema to a valid JSON Schema object. |
| `CLY-MSSQL-SELECTION-INVALID` | The SQL Server pipeline stream selection is invalid: missing, undeclared, duplicate, or bad sync_mode. | Select each declared stream once with sync_mode full_refresh or incremental. |
| `CLY-MSSQL-SOURCE-INVALID` | The SQL Server manifest has an unknown top-level field or a kind other than mssql. | Set kind to mssql and include streams. |
| `CLY-MSSQL-SSL-MODE-INVALID` | The SQL Server source pipeline specifies an unsupported ssl_mode. | Set ssl_mode to verify-full or disable. |
| `CLY-MSSQL-STREAM-DUPLICATE` | Two SQL Server source streams share one name. | Give each source stream a unique name. |
| `CLY-MSSQL-STREAM-INVALID` | A SQL Server source stream has a missing, mistyped, or unknown field. | Give each stream a valid name and only allowed fields. |
| `CLY-MSSQL-STREAMS-INVALID` | The SQL Server source must declare between 1 and 256 streams. | Declare between 1 and 256 streams in the manifest. |

## mysql

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-MYSQL-CDC-CHARSET` | A column of a MySQL change capture has a character set whose text in the binary log Clyote does not decode. | Convert the column to utf8mb4, leave it out of the stream's columns, or read the table with replication_method standard. |
| `CLY-MYSQL-CDC-PRIVILEGE` | The MySQL user of a source with change capture lacks a privilege that capture needs. | Grant the privilege the message names to the user of source.secrets, then run check again. |
| `CLY-MYSQL-CDC-RELATION-UNSUPPORTED` | A stream of a MySQL change capture names a view or another relation that is not a base table. The binary log holds no change of it. | Name the tables behind the view as streams, or read the view with replication_method: standard. |
| `CLY-MYSQL-CDC-SETTINGS` | The MySQL server does not write its binary log as change capture needs it. | Change the server setting the message names, or read the tables with replication_method standard. |
| `CLY-MYSQL-CDC-TABLE-MISSING` | A stream of a MySQL change capture names a table the server does not have, so no change can be read for it. | Correct the table name in the stream or remove the stream. After a rename, name the new table. |
| `CLY-MYSQL-CONFIG-INVALID` | The MySQL source pipeline has a missing or invalid config object. | Provide host, database, and username in source.config. |
| `CLY-MYSQL-CURSOR-INVALID` | A MySQL source stream cursor_field is not a safe SQL column identifier. | Set cursor_field to a valid column name. |
| `CLY-MYSQL-CURSOR-KIND-INVALID` | A MySQL source stream cursor_kind is neither incrementing nor datetime, or is set without cursor_field. | Use cursor_kind: incrementing or datetime together with cursor_field. |
| `CLY-MYSQL-DESTINATION-CONTROL-STATE-INVALID` | The control table, the lease or the run record does not match this run, or a foreign table has the control table's name. Nothing of the run was published. | Run again. If it repeats, see clyote_control_objects in the database and the run log, or use another database. |
| `CLY-MYSQL-DESTINATION-CURSOR-INVALID` | A deduplicating stream ranks rows by a cursor field that the schema does not declare as a typed column. | Declare the cursor field in the schema with a type, or choose another cursor_field. |
| `CLY-MYSQL-DESTINATION-DATABASE-FAILED` | MySQL refused, or the connection lost, a statement of the run; the step names which. Nothing of the run was published. | Check the server, the account privileges and the network, then run again. |
| `CLY-MYSQL-DESTINATION-INVALID` | The destination block or the schema of a MySQL destination is invalid. | Fix destination.config or the schema the message names; clyote show destination mysql lists the values this destination takes. |
| `CLY-MYSQL-DESTINATION-KEY-CONFLICT` | The table was built for another key policy (keyed or not, or other key fields), and a table is never rebuilt in place. | Use another table_prefix, or drop the table yourself, or return to the earlier write mode. |
| `CLY-MYSQL-DESTINATION-TABLE-NAME-CONFLICT` | A stream table would have the name of the control table or of another stream table. | Change table_prefix, or rename one of the streams. |
| `CLY-MYSQL-DESTINATION-TABLE-NAME-INVALID` | A stream table name is not a safe identifier or is over 64 characters. | Shorten table_prefix or the stream name. |
| `CLY-MYSQL-DESTINATION-TABLE-NOT-OWNED` | A table of that name exists that this pipeline and stream did not create, so it is neither written nor dropped. | Use another table_prefix or database, or remove the table yourself. |
| `CLY-MYSQL-DESTINATION-TYPE-CONFLICT` | A column of the table has a different type than the record schema declares; the destination never converts or drops a column. | Restore the earlier schema, or migrate the column yourself. |
| `CLY-MYSQL-DESTINATION-VALUE-REFUSED` | A record holds a value its column cannot take, such as a date that does not exist, a decimal that would lose digits, or a record that is not an object. | Correct the value at the source, or declare the field with a type that fits. |
| `CLY-MYSQL-IDENTIFIER-INVALID` | A MySQL table or stream name is not a safe SQL identifier. | Start each name with a letter or underscore and use only letters, digits, and underscores. |
| `CLY-MYSQL-PASSWORD-REFERENCE-MISSING` | The MySQL source has no password in secrets. | Supply the password by reference at source.secrets.password. |
| `CLY-MYSQL-PRIMARY-KEY-INVALID` | A MySQL source stream primary_key is not a non-empty list of safe column names. | Set primary_key to a non-empty array of simple column names. |
| `CLY-MYSQL-SCHEMA-INVALID` | A MySQL source stream json_schema is not a JSON Schema object. | Set json_schema to a valid JSON Schema object. |
| `CLY-MYSQL-SELECTION-INVALID` | The MySQL pipeline stream selection is invalid: missing, undeclared, duplicate, or bad sync_mode. | Select each declared stream once with sync_mode full_refresh or incremental. |
| `CLY-MYSQL-SOURCE-INVALID` | The MySQL manifest has an unknown top-level field or a kind other than mysql. | Set kind to mysql and include streams. |
| `CLY-MYSQL-SSL-MODE-INVALID` | The MySQL source pipeline specifies an unsupported ssl_mode. | Set ssl_mode to verify-full or disable. |
| `CLY-MYSQL-STREAM-DUPLICATE` | Two MySQL source streams share one name. | Give each source stream a unique name. |
| `CLY-MYSQL-STREAM-INVALID` | A MySQL source stream has a missing, mistyped, or unknown field. | Give each stream a valid name and only allowed fields. |
| `CLY-MYSQL-STREAMS-INVALID` | The MySQL source must declare between 1 and 256 streams. | Declare between 1 and 256 streams in the manifest. |

## notify

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-NOTIFY-NOT-DELIVERED` | A notify target did not get its notice, or the run history that recovery is read from could not be read. The run is unchanged. | See reason. The secret in notify.url must hold a reachable https address (a private host needs network.allow_hosts). Test with clyote check pipeline --notify. |
| `address_refused` | The notify address could not be reached or was refused. | Check the URL of the notify target, then send the test again with check --notify. |
| `certificate_refused` | The certificate of the notify address was not accepted. | Use an address with a valid certificate. |
| `no_target` | The Pipeline has no notify target. | Add a notify block, or leave --notify out. |
| `redirect_refused` | The notify address answered with a redirect, which is not followed. | Use the final address. |
| `status_refused` | The notify address answered with an error status. | Check the address and its credentials. |

## only

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-ONLY-LIST-INVALID` | enrich.<stage>.only names no source or both, or its stream is not a full-refresh stream of its own, or its list cannot be read. | Name one of path or stream, make the stream a full_refresh stream of its own, and check the list's key column. |

## operation

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-OPERATION-COLUMN-COLLISION` | Two operations produce a column of the same name. | Rename one operation. |
| `ENR-OPERATION-KIND-INVALID` | The kind is not transcription, summary, sentiment, classification, structured or analysis. | Use one of the six kinds. |
| `ENR-OPERATION-NAME-COLLIDES` | An operation name, or a column it produces, is the name of an input column. | Rename the operation. |
| `ENR-OPERATION-NAME-INVALID` | An operation name is not a lower-case identifier of at most 32 bytes. | Use letters, digits and underscores, starting with a letter. |
| `cancelled` | The operation was cancelled. | Rerun the operation when it can finish. |

## order

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-ORDER-BY-NOT-DECLARED` | order_by names a column that the table's schema does not declare. | Declare the column in the table schema under enrich.<stage>.outputs.<table>.schema, or use _clyote_enrich_enriched_at. |

## output

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-OUTPUT-INVALID` | A produced row does not fit the table schema, so nothing is published and a repeat fails until the pipeline or its input changes. Paid results are cached. | See column, declared_type and found_type, then fix enrich.<stage>.outputs.<table>.schema or the input. The next run does not pay again. |

## parallel

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-PARALLEL-INVALID` | extract.parallel is not a whole number from 1 to 32. | Set parallel under extract to a whole number from 1 to 32, or remove it. |

## partition

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-PARTITION-DATE-INVALID` | A record cannot be placed in a daily partition: its partition date is null or invalid, or it already has the partition column. | Fix the source date value, or set fallback_invalid to true to use the extraction day for null or invalid values. |
| `CLY-PARTITION-RETRY-CONFIG-INVALID` | The partition_retry block of a stream is malformed: unknown field, duration or count out of range, or initial_backoff above max_backoff. | Correct the partition_retry block to match schemas/clyote-pipeline.schema.json; each diagnostic path names the field. |
| `CLY-PARTITION-RETRY-UNSUPPORTED` | A stream declares partition_retry but is not an incremental child read once per parent record with a datetime cursor and no step. | Remove partition_retry, or declare it on a child with one ParentPartitions parent, incremental_dependency and no extra_fields. |

## pipeline

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-PIPELINE-ADD-FLOW-STYLE` | create stage found the tool's stages written in flow style, which it does not extend line by line. | Add the stage by hand, or rewrite the tool's stages as a block. |
| `CLY-PIPELINE-ADD-REFUSED` | create stage refused its flags or the result: nothing was written. | Read the message, fix the flag, and run the command again. |
| `CLY-PIPELINE-BUNDLE-MISSING` | A Pipeline document lives in a folder named pipelines, beside the manifests folder that holds its manifest. | Move the Pipeline file to <bundle>/pipelines/<id>/pipeline.yaml, with its manifest at <bundle>/manifests/<id>/manifest.yaml. |
| `CLY-PIPELINE-CLIENT-CERTIFICATE-INVALID` | network.client_certificate must be the name of one secrets key, at most 128 bytes. | Set network.client_certificate to the name of one key in secrets, at most 128 bytes. |
| `CLY-PIPELINE-DESTINATION-MISMATCH` | Selected destination type does not match the type of the destination block. | Select a destination whose type is the type of the destination block, or change the block to match. |
| `CLY-PIPELINE-DESTINATION-REQUIRED` | The command writes to or reads from a destination, and the Pipeline has no destination block. | Add a `destination` block, or write it again: `clyote create pipeline NAME --source ID --destination local --force`; sample and check need none. |
| `CLY-PIPELINE-FIELD-INVALID` | Configured schema properties must be an object within the property and byte limits. | Declare the schema properties as an object within the property count and byte limits. |
| `CLY-PIPELINE-ID-INVALID` | Pipeline requires a valid id. | Set the pipeline id to a lowercase identifier of letters, digits, hyphens and underscores. |
| `CLY-PIPELINE-ID-REQUIRED` | Source execution requires a stable pipeline identity. | Set id in the Pipeline document; a run needs a stable pipeline identity. |
| `CLY-PIPELINE-INTERACTIVE-REFUSED` | create pipeline was asked to ask (--interactive) but stdin is not a terminal. | Run it on a terminal, or give every value with --source-value, --source-secret, --destination-value and --destination-secret and pass --yes. |
| `CLY-PIPELINE-LIMITS-INVALID` | A pipeline's limits block has a field Clyote does not know, or a value outside its allowed range. | Set only the limits fields the message names, each as a whole number within its range (soft_stop as a fraction from 0.1 to 1). |
| `CLY-PIPELINE-RAW-NAME-DUPLICATE` | Two selected streams of the pipeline would publish to the same raw folder. | Give one of the streams its own raw_name. |
| `CLY-PIPELINE-RAW-NAME-INVALID` | A stream's raw_name is not one path segment of letters, digits, dots, underscores or hyphens starting with a letter or a digit. | Set raw_name to a name such as conversations, or remove it to use the stream's name. |
| `CLY-PIPELINE-SAMPLE-FAILED` | create pipeline could not read a sample of the source it was writing a manifest for, so it wrote no file. | Fix what the message says, usually the URL, the authentication or an unset environment variable, and run it again. |
| `CLY-PIPELINE-SOURCE-ALIAS-INVALID` | source.alias is not one path segment of letters, digits, dots, underscores or hyphens starting with a letter or a digit. | Set source.alias to a name such as stripe_eu, or remove it to use the source's name. |
| `CLY-PIPELINE-STREAM-INVALID` | A --stream names no stream of the manifest, an unsupported sync mode, a stream of several namespaces without its namespace, or the same stream twice. | Run `clyote show source <id>` for the streams and their sync modes, and name each stream once. |
| `CLY-PIPELINE-STREAM-POLICY-AMBIGUOUS` | A stream with a write_mode or date_partitioning of its own needs a name unique across source namespaces. | Rename the streams so each stream with its own write_mode or date_partitioning has a name that no other source namespace uses. |
| `CLY-PIPELINE-STREAM-POLICY-INVALID` | A stream's own write_mode and date_partitioning must be valid settings. | Set the stream's own write_mode and date_partitioning to values the destination supports; the message names the setting. |
| `CLY-PIPELINE-STREAM-POLICY-UNKNOWN` | A stream with a write_mode or date_partitioning of its own is not declared by the source. | Remove the stream's own write_mode or date_partitioning, or name a stream the source declares. |
| `CLY-PIPELINE-STREAM-SCHEMA-INVALID` | A stream's schema must be a valid self-contained JSON Schema object. | Make the stream's schema a valid, self-contained JSON Schema object with no remote references. |
| `CLY-PIPELINE-STREAM-SCHEMA-UNKNOWN` | A stream schema names a stream the source does not declare. | Rename the schema entry to a stream the source declares, or remove it. |
| `CLY-PIPELINE-WRITE-REFUSED` | create pipeline did not write: a file exists with other content, a path holds a link, product.lock differs from this binary, or a directory cannot be written. | Use --force to replace the files clyote generated, choose another name or --dir, or remove the link. |
| `pipeline_active` | The pipeline has an active lease or needs reconciliation. | Wait for the active operation or reconcile its provider state before retrying. |
| `pipeline_not_found` | No committed control state was found for the pipeline. | Check the pipeline ID and control location and confirm the pipeline has run. |

## postgres

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-POSTGRES-AUTH-INVALID` | The pipeline auth mode is neither password nor gcp_iam. | Use auth: password or auth: gcp_iam. |
| `CLY-POSTGRES-CDC-COLUMNS-CHANGED` | A change in the log holds its columns under other names than the table has now, so columns: would leave a value out of it. | Name the columns in columns: as the table has them now, then run clyote reset state pipeline <pipeline>.<stream> for a new snapshot. |
| `CLY-POSTGRES-CDC-RELATION-UNSUPPORTED` | A stream of a PostgreSQL change capture names a relation whose changes the log does not report under that name. | Name an ordinary logged table as the stream, as the message says, or read the relation with replication_method standard. |
| `CLY-POSTGRES-CLIENT-CERTIFICATE-INCOMPLETE` | Client authentication names only one of client_certificate and client_key. | Supply both in secrets, or neither. |
| `CLY-POSTGRES-CLIENT-CERTIFICATE-NEEDS-TLS` | Client authentication is configured with ssl_mode disable. | Use verify-full with a client certificate. |
| `CLY-POSTGRES-CONFIG-INVALID` | The PostgreSQL pipeline has no config object. | Add a config object to the PostgreSQL pipeline. |
| `CLY-POSTGRES-CURSOR-INVALID` | A stream's cursor_field is not a string or not a safe PostgreSQL column identifier. | Set cursor_field to one simple PostgreSQL column name. |
| `CLY-POSTGRES-CURSOR-KIND-INVALID` | A stream's cursor_kind is neither incrementing nor datetime, or is set without a cursor_field. | Use cursor_kind: incrementing (the default) or cursor_kind: datetime with a cursor_field. |
| `CLY-POSTGRES-DESTINATION-COLUMN-UNFILLABLE` | The table has a NOT NULL column the record schema does not declare, so the destination cannot fill it. | Drop the NOT NULL constraint, declare the column in the schema, or use another table_prefix. |
| `CLY-POSTGRES-DESTINATION-CONTROL-STATE-INVALID` | The control table, the lease or the run record does not match this run; the step names which. Nothing of the run was published. | Run again. If it repeats, see the control table of the target schema and the run log. |
| `CLY-POSTGRES-DESTINATION-CURSOR-INVALID` | A deduplicating stream ranks rows by a cursor field that the schema does not declare as a typed column. | Declare the cursor field in the schema with a type, or choose another cursor_field. |
| `CLY-POSTGRES-DESTINATION-DATABASE-FAILED` | PostgreSQL refused, or the connection lost, a statement of the run; the step names which. Nothing of the run was published. | Check the server, the role privileges and the statement timeout, then run again. |
| `CLY-POSTGRES-DESTINATION-INVALID` | The destination block or the schema of a PostgreSQL destination is invalid. | Fix destination.config or the schema the message names; clyote show destination postgres lists the values this destination takes. |
| `CLY-POSTGRES-DESTINATION-KEY-CONFLICT` | The unique index on the primary key cannot be created: the table already holds duplicate keys, or an index of that name differs. | Remove the duplicates or the index yourself, or use another table_prefix. |
| `CLY-POSTGRES-DESTINATION-MISMATCH` | PostgreSQL destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |
| `CLY-POSTGRES-DESTINATION-TABLE-NAME-CONFLICT` | A stream table would have the name of the control table, of a view of the runs or of another stream table. | Change table_prefix, or rename one of the streams. |
| `CLY-POSTGRES-DESTINATION-TABLE-NAME-INVALID` | A stream table name is not a safe identifier or is over 63 bytes, which PostgreSQL would truncate. | Shorten table_prefix or the stream name. |
| `CLY-POSTGRES-DESTINATION-TABLE-NOT-OWNED` | A table of that name exists that this pipeline did not create, so it is neither written nor dropped. | Use another table_prefix or target_schema, or remove the table yourself. |
| `CLY-POSTGRES-DESTINATION-TYPE-CONFLICT` | A column of the table has a different type than the record schema declares; the destination never converts or drops a column. | Restore the earlier schema, or migrate the column yourself. |
| `CLY-POSTGRES-DESTINATION-VALUE-REFUSED` | A record holds a value its column cannot take, such as a NUL character or a wrong type; the step names the reason. | Correct the value at the source, or declare the field with a type that fits. |
| `CLY-POSTGRES-IAM-NEEDS-TLS` | GCP IAM database authentication requires TLS. | Enable TLS (remove tls: off) when using GCP IAM authentication. |
| `CLY-POSTGRES-IAM-NOT-COMPILED` | The pipeline selects GCP IAM authentication but this build does not include the gcp-iam feature. | Rebuild with the postgres-iam feature set, or use password authentication. |
| `CLY-POSTGRES-IDENTIFIER-INVALID` | A schema, table or stream name is not a simple PostgreSQL identifier. | Start each name with a letter or underscore, then use only letters, digits and underscores. |
| `CLY-POSTGRES-PASSWORD-REFERENCE-MISSING` | The PostgreSQL source has no password in secrets. | Supply the password by reference at secrets.password. |
| `CLY-POSTGRES-PRIMARY-KEY-INVALID` | A stream's primary_key is not a non-empty list of safe column names. | Set primary_key to a non-empty array of simple column names. |
| `CLY-POSTGRES-RUN-VIEWS-NOT-CREATED` | The SQL views of the runs could not be made beside the control table; the run goes on without them. | Grant CREATE on the schema to the role of the run, or run once as the views' owner; docs/operations/run-tables.md has the statements. |
| `CLY-POSTGRES-SCHEMA-INVALID` | A stream's json_schema is not a JSON Schema object. | Set json_schema to a JSON Schema object for the stream. |
| `CLY-POSTGRES-SELECTION-INVALID` | The pipeline's stream selection is invalid: it selects no stream, an undeclared or repeated stream, or a bad sync_mode. | Select each declared stream once, with sync_mode full_refresh or incremental, and a cursor_field for incremental. |
| `CLY-POSTGRES-SOURCE-INVALID` | The PostgreSQL manifest has an unknown top-level field or a kind other than postgres. | Set kind to postgres and keep only the kind and streams fields at the top level. |
| `CLY-POSTGRES-SSL-MODE-INVALID` | The PostgreSQL pipeline specifies an unsupported SSL mode. | Set ssl_mode to verify-full or disable. |
| `CLY-POSTGRES-STREAM-DUPLICATE` | Two PostgreSQL source streams share one name. | Give each source stream a unique name. |
| `CLY-POSTGRES-STREAM-INVALID` | A PostgreSQL source stream has a missing, mistyped or unknown field. | Give each stream a string name, a string schema if set, and only its allowed fields. |
| `CLY-POSTGRES-STREAMS-INVALID` | The PostgreSQL source must declare between 1 and 256 streams. | Declare between 1 and 256 streams in the manifest. |

## pricing

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-PRICING-MISSING` | Model pricing is missing, so cost is unknown. | Set enrich.<stage>.model.pricing to the model prices per million tokens. |

## primary

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-PRIMARY-KEY-INVALID` | The source primary_key is not a field name, a list of top-level fields, or a list of non-empty nested paths, or it repeats a path. | Declare primary_key as one field, or as a list of distinct, non-empty field paths. |
| `CLY-PRIMARY-KEY-REQUIRED` | Deduplicated destination modes require a non-empty source primary_key. | Declare a non-empty primary_key for the stream in the manifest, or use write_mode append or overwrite. |
| `CLY-PRIMARY-KEY-SCHEMA-MISMATCH` | Every primary-key path must resolve to a declared field in the stream's local schema. | Declare each primary-key path as a field in the local schema of the stream, or correct the path. |

## prompt

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-PROMPT-FILE-UNREADABLE` | A prompt file cannot be read, or is not a valid MiniJinja template. | Fix the path or the template syntax. |
| `ENR-PROMPT-LIMIT` | A prompt or metadata template passes a limit of one render: 256 KiB of template, 10000000 steps or 64 MiB of text. | Shorten the template, or take out the loop that repeats a text, and run again. |

## protect

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-PROTECT-CHANGED` | protect or protect_key changed on a stream with written rows. Only an overwrite of a view, or a run after a state reset, takes the change. | Reset the stream with clyote reset state pipeline and reload it, or write it under a new stream name. |
| `CLY-PROTECT-CURSOR` | protect names a cursor field or a field of the streaming position, whose value is kept in the state. | Remove the field from protect, or use a cursor that holds nothing to protect. |
| `CLY-PROTECT-FIELD-IN-TEXT` | protect names a field inside an object, and the source gives an object as text, so a run stops at the first such value. | Protect the whole column. A column whose name holds the dot is protected as written. |
| `CLY-PROTECT-FIELD-IN-USE` | protect names a field used outside its record: by another stream, the paginator, a filter, a file, partitioning or a quality check. | Remove the field from protect, or remove the use of it that the message names. |
| `CLY-PROTECT-FIELD-MISMATCH` | A record does not fit a protected path (another spelling or shape, a rename, or a column the table did not name), so it is not written. | Write the path in protect as the source sends it. If a column was dropped or renamed, list the stream's columns, or reset the stream. |
| `CLY-PROTECT-FIELD-UNDECLARED` | The stream's schema declares nothing at the level of a protected field, so validate cannot check how it is spelled. | Check the spelling with clyote run pipeline NAME --sample, or declare the field in the manifest. |
| `CLY-PROTECT-FIELD-UNKNOWN` | The stream's schema declares fields at that level and none has the name written in protect. | Correct the name, or declare the field in the manifest. |
| `CLY-PROTECT-FIELD-UNSEEN` | No record of the run had a protected field. | Check the spelling. If the source renamed the field, its value is not protected. |
| `CLY-PROTECT-INVALID` | A protect map is malformed, is on a stream the source does not read, or leaves a stream schema that does not compile. | Write protect as a map of field paths to hash or drop, on a stream the source lists. The message names the rule. |
| `CLY-PROTECT-KEY-CHANGED` | protect_key changed since the last committed run: values hashed from now on do not match the older rows. | Restore the earlier key to keep them matching, or reload the stream so that every row is hashed under one key. |
| `CLY-PROTECT-KEY-INVALID` | protect_key does not name a secret, or the secret it names holds fewer than 32 bytes. | Set output.protect_key to a reference such as env:NAME, to a value of at least 32 bytes. |
| `CLY-PROTECT-KEY-REQUIRED` | A field is hashed and the Pipeline has no protect_key. | Add output.protect_key with the name of a secret, such as env:NAME. |
| `CLY-PROTECT-PRIMARY-KEY` | protect drops a field of the primary key, which rows are matched on. | Use hash, which keeps rows matching. |
| `CLY-PROTECT-RECORDING` | sample or check was asked to record a Pipeline with protect: a recording keeps what the source sent. | Run without --record, or record test data with a Pipeline without protect. |
| `CLY-PROTECT-SOURCE-UNSUPPORTED` | protect is on a view, or on a source that a transform or enrich stage reads itself, so it cannot be applied. | Add protect to the Pipeline that writes the rows, and let the view or the stage read its output. |

## protobuf

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-PROTOBUF-DESCRIPTOR-OUTSIDE-BUNDLE` | The descriptor file of a protobuf decoder is outside the directory of the manifest. | Put the compiled descriptor set inside the manifest's folder and name it with a relative path in decoder.descriptor. |
| `CLY-PROTOBUF-DESCRIPTOR-READ` | The descriptor file of a protobuf decoder could not be read, or is empty. | Check that decoder.descriptor names an existing, non-empty file next to the manifest. |
| `CLY-PROTOBUF-DESCRIPTOR-TOO-LARGE` | The descriptor file of a protobuf decoder is larger than 4 MiB. | Build the descriptor set from the proto files the message needs, not from the whole API. |

## provider

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-PROVIDER-UNSUPPORTED` | The stage asks for something its model provider cannot do, such as audio, batch jobs or a thinking budget. | Remove what the message names, or set enrich.<stage>.model.provider to one of the providers it lists as able. |

## pubsub

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-PUBSUB-DESTINATION-INVALID` | The destination block of a Google Cloud Pub/Sub destination is invalid. | Provide project, topic, and valid optional settings in destination.config. |

## quality

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-QUALITY-CHECK-FAILED` | A data-quality check with on_fail fail did not pass, so the run did not commit and the cursor and the previous result stay. | Read the failed checks in the clyote_quality_checks event or in clyote status pipeline, then fix the data or the check, or set on_fail to warn. |
| `CLY-QUALITY-CONFIG-INVALID` | The quality block of a stream is malformed: an unknown check or field, a count, a field path, a duration or an on_fail value out of range. | Correct the quality block to match schemas/clyote-pipeline.schema.json; each diagnostic path names the field. |
| `CLY-QUALITY-FRESHNESS-FAILED` | The newest value of the freshness field is older than max_age, or the commit unit holds no readable timestamp. | Check why the source stopped producing new records, or raise max_age, or set on_fail to warn. |
| `CLY-QUALITY-MIN-RECORDS-FAILED` | The commit unit holds fewer records than min_records. | Check why the source returned fewer records, or lower min_records, or set on_fail to warn. |
| `CLY-QUALITY-NOT-NULL-FAILED` | At least one record of the commit unit leaves a not_null field null or absent. | Fix the source data, or remove the field from not_null, or set on_fail to warn. |
| `CLY-QUALITY-SOURCE-UNSUPPORTED` | A stream of a source with its own document format, such as a files source, declares a quality block, which that source does not run. | Remove the quality block from the stream, or read the data through a manifest source. |
| `CLY-QUALITY-VALID-RECORDS-FAILED` | The share of records of the commit unit that do not match the stream's declared schema or had a value written as null is above valid_records.max_invalid_ratio. | Read the clyote_quality_checks and clyote_schema_validation events, fix the source or the declared schema, raise max_invalid_ratio, or set on_fail to warn. |

## query

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-QUERY-LIMIT-EXCEEDED` | The query passed a limit of the engine: input rows, input bytes or memory. No result was made from part of the rows. | Select fewer columns, group or filter in the SQL, or write a transform stage that keeps a smaller table and query it. |
| `CLY-QUERY-READ-FAILED` | A committed table could not be read from the destination, so the query gave no result. | Check that the destination is reachable and its objects are intact, then run the query again. |
| `CLY-QUERY-SQL-INVALID` | The SQL is not one SELECT, does not plan over the tables, or two of its result columns share a name. | Give one SELECT over the tables of the pipeline, with a name of its own for each result column. |
| `CLY-QUERY-TABLE-AMBIGUOUS` | A table name in the SQL is shared by two tables of the pipeline, such as a stream and a table a stage writes. | Rename the table of the stage in its outputs, so that each name stands for one table. |
| `CLY-QUERY-TABLE-NOT-COMMITTED` | A table the SQL reads has no committed rows yet. | Commit it as the message says, then run the query again. |
| `CLY-QUERY-TABLE-UNKNOWN` | The SQL reads a table that the pipeline does not have under a name SQL can use. | Name a selected stream or a table a stage writes, in lower case; `clyote query pipeline NAME` with no SELECT lists a Pipeline's tables. |
| `CLY-QUERY-TIMEOUT` | The query was still running at the deadline of the pipeline. | Make the query smaller, or raise limits.deadline_seconds in the pipeline. |

## read

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-READ-SOURCE-IDENTITY-UNSUPPORTED` | clyote run pipeline --sample --all-records cannot bind the state it is given, or the state it prints, to source_identity. | Use clyote run pipeline for a pipeline that sets source_identity, or omit source_identity for a read. |

## record

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-RECORD-AS-INVALID` | destination.record_as holds a word other than json, fields and flat. | Write record_as: json, fields or flat, or remove it. |
| `CLY-RECORD-AS-NAME-TAKEN` | With record_as: flat, two fields give one column name, or one gives a name Clyote keeps. Names differing only in upper case are one. | Leave the field out of the stream's schema, or use record_as: fields. |
| `CLY-RECORD-AS-NAME-TOO-LONG` | With record_as: flat, a column name made of the names of nested fields is longer than the destination takes. | Leave the field out of the stream's schema, or use record_as: fields. |
| `CLY-RECORD-AS-UNSUPPORTED` | The destination or the source of the pipeline does not take this record_as value. | Remove record_as, or use a value the message names. For a view source, set it in the pipeline that writes the table it reads. |

## recording

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-RECORDING-INVALID` | The folder given to --replay is not a recording this build reads: a file is missing, was changed after it was made, or has another format. | Record again with --record, or give --replay the folder of a recording. |
| `CLY-RECORDING-IO` | The folder given to --record exists already, or a recording file or the pipeline document copied beside it could not be written or read. | Give --record a folder that does not exist, under a parent you can write to. |
| `CLY-RECORDING-REFUSED` | The recording would hold a credential or pass a bound, so nothing was written: a secret under 8 bytes, a token from an answer, a big body, too many requests. | Record with a longer test credential, a lower --pages or page size, and a source that takes its credential from a secret. |
| `CLY-RECORDING-UNMATCHED` | A request of the replayed run is in no recorded exchange (method, URL and body must match), so the manifest or pipeline differs from the recording. | Restore the manifest or pipeline, or record again after the change. The message names the method, the path and the query parameter names. |
| `CLY-RECORDING-UNUSED` | A recorded exchange was not asked for by the replayed run, so the manifest or pipeline no longer sends a request that the recording holds. | Restore the manifest or pipeline, or record again after the change. |

## redshift

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-REDSHIFT-CONFIG` | The destination block of a Redshift destination is invalid. | Correct the value at the reported path. The database schema is target_schema; schema is the record schema of the pipeline. |
| `CLY-REDSHIFT-DESTINATION-BATCH-TOO-LARGE` | The run needs more statements, or a larger one, than one Redshift Data API batch takes, so it cannot be one transaction. Nothing was published. | Select fewer streams: a batch holds 40 statements, which is 17 streams with overwrite and 35 with append. |
| `CLY-REDSHIFT-DESTINATION-LAYOUT-MISMATCH` | A stream table has other columns, column types or order than the run writes, or no mark of this pipeline and stream. Nothing was changed. | Drop or rename the table, or select another target_schema. A table with no mark: drop it or mark it as the destination page says. |
| `CLY-REDSHIFT-DESTINATION-MISMATCH` | Redshift destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |
| `CLY-REDSHIFT-DESTINATION-ROW-TOO-LARGE` | A record needs a staging statement over 100 KB, which the Data API does not take. Text with a backslash takes twice its length. Nothing was published. | Shorten the long fields or the records at the source. Such text of about 49,000 bytes cannot be staged. |
| `CLY-REDSHIFT-DESTINATION-TABLE-NAME-CONFLICT` | Two selected streams would write the same Redshift table. Names are compared without regard to case. | Rename one of the streams, or select them in separate pipelines with different target_schema values. |
| `CLY-REDSHIFT-DESTINATION-TABLE-NAME-INVALID` | A stream table name is empty, longer than 127 bytes, or starts with the reserved prefix _clyote_. | Rename the stream. |
| `CLY-REDSHIFT-DESTINATION-VALUE-REFUSED` | A record holds a value that its declared column cannot hold. Nothing was sent to Redshift. | Correct the type the record schema declares for the field, or the source value. |

## repair

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-REPAIR-BEFORE-START-DATE` | A repair's --from is before the stream's start date. | Move the start date earlier, or add --allow-before-start-date. |
| `CLY-REPAIR-BOUND-FROM-CONFIG` | A request template reads a configuration key that the cursor's start or end also reads, so the request would carry the configured date instead of the window's. | Send the window through the start and end options or stream_interval. |
| `CLY-REPAIR-BOUND-UNREPRESENTABLE` | A window bound is not held by the table's cursor column (a DATE column and a bound that is not midnight, or a narrower timestamp). It stops before any request. | Use bounds and a --step the column's type can hold (whole days for a DATE column), or declare the cursor column as a timestamp of the precision the bounds need. |
| `CLY-REPAIR-COUNT-UNSUPPORTED` | The plan asks for --count source with skip_existing or when_changed on a table destination, which cannot compare source rows to the table's before reading them. | Use --count metadata or --count data, or --dedup replace. |
| `CLY-REPAIR-CURSOR-COLUMN-TYPE` | A repair with --dedup replace replaces rows by the cursor column, and the table's cursor column is not a date or a timestamp. The repair stops before it reads. | Use --dedup skip_existing or --dedup when_changed on a stream with a primary key, or declare the cursor column as a date or a timestamp. |
| `CLY-REPAIR-CURSOR-FORMAT-COARSER` | The request cursor format is coarser than a format the stream reads, so the tail of each window is never requested. The repair stops before its first request. | Use a stream whose request format is as fine as the formats it reads, or remove the finer read formats from the manifest. |
| `CLY-REPAIR-CURSOR-MISSING` | A record read for a repair has no cursor value in the cursor's date format, so the repair cannot place it in a window. | Fix the source data, or abandon the repair. |
| `CLY-REPAIR-CURSOR-UNSUPPORTED` | A repair names a stream that is not incremental on a datetime cursor, so it has no range to repair. | Run the pipeline; this stream has no range to repair. |
| `CLY-REPAIR-DEDUP-FORMAT-UNSUPPORTED` | A repair asks for skip_existing or when_changed on non-Parquet output, which the deduplication read cannot open. | Use --dedup replace. |
| `CLY-REPAIR-DEDUP-MEMORY` | The keys of a folder a repair window touches do not fit the run's memory budget, so nothing of the window was committed. | Raise --memory-limit-bytes, or repair that range with --dedup replace, which keeps no keys in memory. |
| `CLY-REPAIR-DEDUP-NOT-APPLICABLE` | A repair gives a --dedup value for an append_deduped stream, which merges each window by its own rule and takes none. | Leave --dedup out. |
| `CLY-REPAIR-DEDUP-READ` | The committed rows of a folder could not be read for a repair's deduplication, so nothing of the window was committed. | Run the repair again once storage is readable. |
| `CLY-REPAIR-DEDUP-REQUIRED` | A repair of an append stream names no --dedup value. | Use --dedup replace, skip_existing or when_changed; repair --plan prints the value to use. |
| `CLY-REPAIR-DEDUP-REQUIRES-KEY` | A repair asks for skip_existing or when_changed on a stream that declares no primary key. | Use --dedup replace, or declare the key in the manifest. |
| `CLY-REPAIR-DESTINATION-UNSUPPORTED` | The destination type takes no part in a repair, or not in this mode. Object stores and table destinations that name a repair in their manifest do. | Run the pipeline; this destination type is not repaired in this release. |
| `CLY-REPAIR-IDENTITY-MISMATCH` | The documents give another cursor or output identity than the committed view, so a repair would append under a different identity. | Restore the documents the view was written with, or abandon the repair. |
| `CLY-REPAIR-KEY-COLUMN` | A repair with --dedup skip_existing or when_changed compares the primary key in the table, and a key path is not a declared column. It stops before it reads. | Use --dedup replace, or declare each key path as a top-level column in the destination's schema. |
| `CLY-REPAIR-LIMIT` | A pipeline holds as many repairs as its commit pointer carries, so a new repair is not created. | Abandon repairs you no longer need, complete ones first. |
| `CLY-REPAIR-NO-END-BOUND` | A repair names a stream that sends no window end to the API, so a repair could not bound what it reads or how many requests it takes. | Declare the end option on the incremental block if the API takes one, or add `--client-side-range` to keep only the rows of the range. |
| `CLY-REPAIR-NO-LIVE-CURSOR` | A repair names a stream with no committed cursor, so there is no live position for the repair to fill behind. | Run the pipeline with clyote run pipeline, then repair. |
| `CLY-REPAIR-NO-START-BOUND` | A repair names a stream that sends no window start to the API, so each window would read the same data. | Declare the start option on the incremental block, or add `--client-side-range` to read each partition to the present once and keep only the rows of the range. |
| `CLY-REPAIR-NOT-FOUND` | No repair of the pipeline has the given ID, so nothing is abandoned. | Check the ID with clyote list repairs pipeline. |
| `CLY-REPAIR-OVERLAP` | A repair's range overlaps an open repair of the same stream. | Continue that repair, or abandon it. |
| `CLY-REPAIR-PARTITION-STATE-FULL` | The saved position is full and may have dropped partitions, so --dedup replace cannot tell which to read again and would delete their rows. | Abandon an open replacing repair first, then use --dedup skip_existing or when_changed, which delete nothing and need a primary key. |
| `CLY-REPAIR-REPLACE-ADDED-CURSOR` | A replacing repair of a date partitioned stream whose add_fields writes the cursor cannot tell which rows of a period to remove. | Use --dedup skip_existing or when_changed, with a primary key, or transform_before_filtering: true in a Pipeline with a new id and destination. |
| `CLY-REPAIR-REPLACE-IGNORED` | A replacing repair got an ignored error that is not a 404 or 410 from a partition or parent, so nothing of the window was committed or deleted. | Run it again when the source answers, or leave a partition or parent that never answers out of the list, which deletes its rows of the period. |
| `CLY-REPAIR-REPLACE-MEMORY` | The objects holding rows of a replacing window do not fit the memory budget to be rewritten, so nothing of the window was committed or deleted. | Raise --memory-limit-bytes and run the repair again. |
| `CLY-REPAIR-REPLACE-READ` | The objects that hold rows of a replacing repair's window could not be read, so nothing of the window was committed or deleted. | Run the repair again once storage is readable. |
| `CLY-REPAIR-RUNNING` | The named repair's run holds the pipeline's lease, so the repair is not abandoned. | Cancel the run, or wait for it. |
| `CLY-REPAIR-STEP-INVALID` | A repair's --step is not positive, is longer than the manifest's step, is not a whole number of granularities, or cuts a window the format cannot write. | Use the manifest's step or a divisor of it, or a shorter range. |
| `CLY-REPAIR-STREAM-NOT-SELECTED` | A repair names a stream the pipeline does not select, so the repair stops before its first request. | Name a stream listed in the pipeline's streams, as clyote list repairs pipeline shows it. |
| `CLY-REPAIR-STREAM-UNSUPPORTED` | A repair names a stream with a files block, a full or incremental switch, or a non-API source. | Run the pipeline; this release does not repair this stream. |
| `CLY-REPAIR-TO-AHEAD-OF-CURSOR` | A repair's --to is after the stream's live cursor, so the repair would extract what the live run will extract. | Use the live cursor as --to, or abandon the repair. |
| `CLY-REPAIR-WINDOW-INVALID` | A repair's --from or --to is not an RFC 3339 instant or a date, or --from is not before --to, so the repair stops before its first request. | Give two instants, --from first. |
| `CLY-REPAIR-WINDOW-UNALIGNED` | A repair's --from or --to cannot be written exactly in the cursor's format, so the repair stops before its first request. | Use the instants the message names. |
| `CLY-REPAIR-WRITE-MODE-UNSUPPORTED` | A repair names a stream whose write mode is not append or append_deduped, which this release does not repair. | Run the pipeline. |
| `low_ratio_invalid` | The --low-ratio of a repair is negative or not a number, so nothing was planned. | Pass a --low-ratio of 0 or more, or leave it out. |
| `max_runs_invalid` | The --max-runs of a repair is outside 1 to 1000, so nothing ran. | Pass a --max-runs from 1 to 1000. |
| `repair_bound_unrepresentable` | The column of the cursor cannot hold the limits of the repair window. | Give the cursor column a date-time, integer or string type, or run a full refresh. |
| `repair_cursor_column_unsupported` | The type of the cursor column cannot be repaired here. | Run a full refresh instead of a repair. |

## repartition

| Code | Meaning | Action |
| --- | --- | --- |
| `repartition_cursor_unsupported` | The state of the source cannot be preserved by repartition. | Use a pipeline with a supported cursor representation. |
| `repartition_deadline_exceeded` | Repartition ran out of time. | Narrow the operation or increase the time limit before retrying. |
| `repartition_input_unsupported` | The committed input cannot be safely repartitioned. | Check that the selected stream has a supported committed object view. |
| `repartition_limit_exceeded` | The committed view exceeds a repartition limit. | Review the input size and adjust the applicable repartition limit. |
| `repartition_limits_invalid` | The requested repartition limits are invalid. | Use valid positive values for the operation's limits. |
| `repartition_plan_invalid` | The repartition plan is invalid. | Generate a fresh plan with clyote ops repartition pipeline --plan --out FILE. |
| `repartition_plan_read_failed` | The repartition plan file could not be read. | Check the plan path and read permissions. |
| `repartition_plan_stale` | The committed input no longer matches the plan. | Generate a fresh plan against the current committed view. |
| `repartition_plan_too_large` | The repartition plan file exceeds its size limit. | Generate a new plan for a smaller operation. |
| `repartition_plan_write_failed` | The repartition plan file could not be written. | Check the output path, available disk space and write permissions. |
| `repartition_schema_unavailable` | The committed schema could not be read. | Check the committed schema object and storage access. |
| `repartition_schema_unsupported` | The committed schema cannot be used for repartition. | Select a stream with a supported committed schema. |
| `repartition_source_provenance_unsupported` | The operation cannot preserve the source provenance. | Choose a stream whose provenance can be preserved by repartition. |
| `repartition_state_unavailable` | The committed control state could not be read. | Check control storage and pipeline state before retrying. |
| `repartition_stream_ambiguous` | The stream name matches more than one stream. | Select the stream and namespace explicitly. |
| `repartition_stream_not_selected` | The requested stream is outside the selected pipeline scope. | Choose a stream selected by the pipeline. |
| `repartition_stream_overrides_unsupported` | The operation does not support the pipeline's stream write overrides. | Select a pipeline with a supported write policy. |
| `repartition_stream_required` | The pipeline selects multiple streams. | Specify the stream to repartition. |
| `repartition_target_policy_required` | The target partition policy is missing. | Configure the target partition policy before generating the plan. |
| `repartition_target_unsupported` | The target partition policy cannot be used. | Choose a supported partition policy and generate a fresh plan. |
| `repartition_unavailable` | Could not initialize repartition for the selected destination. | Check destination.config and storage access. |

## required

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-REQUIRED-COLUMN-MISSING` | The table's schema does not require or declare a column every row has: the primary key, _clyote_enrich_status, or a taxonomy version. | Add the column to required and to properties; `clyote show pipeline <name>.<stage>` prints them. |

## result

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-RESULT-CACHE-FAILED` | The store that holds the result cache or the taxonomy locks failed, so the run stopped: it never pays for a result it cannot keep. | Check the destination's access and run again. |

## retry

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-RETRY-BACKOFF-HEADER-INVALID` | A backoff rule names a response header that is not an RFC 9110 token. | Use a non-empty RFC 9110 token of at most 128 bytes as the header name. |
| `CLY-RETRY-BACKOFF-REGEX-INVALID` | A backoff regex fails to compile within Clyote's limits, such as look-around, backreferences, or a pattern over 512 bytes. | Use a pattern of at most 512 bytes that the Rust regex engine compiles, without look-around or backreferences. |
| `CLY-RETRY-BACKOFF-TEMPLATE-UNSUPPORTED` | A backoff template reads a clock, stream, secret or other disallowed value, or does not render to a usable value. | Limit the template to the inputs its backoff rule allows, and keep secret values out of it. |
| `CLY-RETRY-BACKOFF-UNSUPPORTED` | A backoff rule uses a strategy, field or value that Clyote does not run. | Use one to eight supported strategies, with supported fields and values. |

## rows

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-ROWS-ALL-FAILED` | Every row that was asked failed, so the run committed nothing and the tables stay as they were. | Read the message of the run, fix the cause and run again: the paid results are cached. |

## run

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-RUN-BUDGET` | A declared or measured count, size, or memory use exceeds a Clyote limit, so the run or compile stops. | Raise the limit the run names, such as limits.max_pages. If none is named, check limits.max_records and --memory-limit-bytes, or do less per run. |
| `CLY-RUN-CURSOR-NOT-SORTED` | A stream marked oldest_first listed a record older than one already read. The run warns, stops committing between pages and reads to the end. | Remove oldest_first from the stream's incremental block, or make the request ask the source to sort by the cursor field, oldest first. |
| `CLY-RUN-ENRICH-NOT-ALLOWED` | run was given an enrich stage, or the part enrich, without --with-enrich. It calls a model, which costs money, and naming it is not consent to pay. | Add --with-enrich to run the stage, or --plan to see what it would call. |
| `CLY-RUN-IDEMPOTENCY-KEY-INVALID` | --idempotency-key is not 1 to 128 ASCII letters, digits, `.`, `_`, `:` or `-`, so the run did not start. | Pass a key in that form, or leave it out to have one generated. |
| `CLY-RUN-MAX-RUNS-INVALID` | --max-runs is outside 1 to 1000, so the run did not start. | Pass a --max-runs from 1 to 1000. |
| `CLY-RUN-NO-EXTRACTION` | The part extract was named for a view or files source, which only its stages read: there is no extraction to run. | Leave the part out, or run the stages with NAME.transform or NAME.enrich. |
| `CLY-RUN-NO-PROGRESS` | A run succeeded but advanced no cursor and wrote no record, though a stream could have moved: its stepped window or its parent's window did not finish. | Shorten the stream's incremental step or raise the run's deadline; for a child stream, do the same for its parent. A caught-up stream is not reported. |
| `CLY-RUN-PIPELINE-CONFIG-MISMATCH` | The Pipeline document's SHA-256 differs from the pin in CLYOTE_PIPELINE_CONFIG_SHA256, so nothing was run or read. | Deploy the Pipeline document the pin names, or set the pin to the SHA-256 that validate prints for the document. |
| `CLY-RUN-STAGE-FAILED` | clyote run pipeline committed the extraction and a transform or enrich stage then failed. The extraction is not undone. | Read the stage's code on stderr. Where it is not retryable, fix its cause first; then run the stage alone with clyote run pipeline NAME.STAGE. |
| `CLY-RUN-STEP-ABSENT` | The part named is not one the Pipeline has, so the run did not start. | Name a part the Pipeline has; the message on stderr names them. |
| `CLY-RUN-WEBHOOK-LISTENER-FAILED` | The webhook listener could not start: --webhook-bind is not an IP address, the port is in use, or two streams declare the same path. | Pass an IP address to --webhook-bind, free the port or choose another with --webhook-port, and give each webhook stream its own path. |
| `CLY-RUN-WEBHOOK-NOT-CONFIGURED` | The pipeline declares a webhook stream and --webhook-port was not given, so the run did not start. | Pass --webhook-port, or remove the webhook stream; clyote serve project mode does not host webhook pipelines. |
| `CLY-RUN-WEBHOOK-SECRET-UNAVAILABLE` | A secret named by the webhook auth block is missing from source.secrets, could not be read, or is empty, so the run did not start. | Supply the secret in source.secrets as a reference such as env:NAME, and make sure the variable is set and not empty. |
| `record_context_missing` | Records arrived for a stream the run had not prepared. | Run again; report it if it repeats. |
| `staging_invalid` | The temporary rows of the run do not fit what it recorded. | Run again. |

## sample

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-SAMPLE-IN-PLACE` | This Pipeline cannot be sampled: the stage of a view or files source reads its whole source itself. | Run clyote run pipeline PIPELINE.STAGE --sample to see what the stage gives. |
| `CLY-SAMPLE-NOT-FOUND` | There is no sample to read, or the last one is older than the days kept. | Make one with `clyote run pipeline NAME --sample` or `clyote run source ID --sample`. |
| `CLY-SAMPLE-REPLACED` | Another sample took the place of this one while it was being read. | Run the command again. |
| `CLY-SAMPLE-UNSAFE` | The folder of samples is open to other users or holds a link, or a sample would read or write outside itself. | Name an empty folder in `sample.path` of `settings.yaml`, or close the folder named to others (chmod 700), and sample again. |

## schedule

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-SCHEDULE-INVALID` | An optional schedule must be a five-field numeric Unix-cron expression (minute hour day-of-month month day-of-week). | Write schedule as five numeric Unix-cron fields: minute hour day-of-month month day-of-week. |
| `CLY-SCHEDULE-TIME-ZONE-INVALID` | schedule_time_zone is not an IANA name, has no schedule to be read in, or stands beside interval_seconds. | Write an IANA name such as America/Sao_Paulo beside schedule, and without interval_seconds, or remove schedule_time_zone. |

## schema

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-SCHEMA-BUNDLE-READ` | The directory of the manifest's schema files could not be read. | Check that the directory of the manifest's schema files exists and that this process may read it. |
| `CLY-SCHEMA-DRIFT-ADDITIVE` | A stream's schema has a new nullable field (experimental). The run adds the column, or refuses when schema_drift.additive is refuse. | Leave schema_drift.additive at apply, or set refuse and reset the stream with clyote reset state pipeline. |
| `CLY-SCHEMA-DRIFT-BREAKING` | A stream's schema changed a type in a lossy way, added a required field, or changed the key or cursor (experimental). The run is refused before any write. | Run clyote reset state pipeline for the stream as a refresh, or write it under a new stream name. |
| `CLY-SCHEMA-DRIFT-POLICY-INVALID` | A schema_drift value is not a mapping of additive, removal, widening (apply, keep or refuse as each allows) and undeclared (ignore, warn or refuse). | Use only those keys and values in the output block and in an item of streams. |
| `CLY-SCHEMA-DRIFT-POLICY-UNSUPPORTED` | A schema_drift value the destination type does not support, or an undeclared check with record_as: json, which gives only the keys a column. | Remove the value or choose one the destination supports; docs/reference/schema-drift.md lists them. |
| `CLY-SCHEMA-DRIFT-REMOVAL` | A stream's schema no longer declares a field of the committed output (experimental). The column stays and gets null, or the run is refused. | Declare the field again, keep schema_drift.removal at keep, or reset the stream with clyote reset state pipeline. |
| `CLY-SCHEMA-DRIFT-UNDECLARED` | A commit unit's records carry a top-level field the schema does not declare and schema_drift.undeclared is refuse (experimental): no commit, cursor not moved. | Declare the field in the stream's schema (clyote detect schema source reads it from a sample), or set schema_drift.undeclared to warn or ignore. |
| `CLY-SCHEMA-DRIFT-WIDENING` | A stream's field changed to a type that holds every earlier value (experimental). Refused unless schema_drift.widening is apply and the destination allows it. | Set schema_drift.widening to apply, declare the old type again, or reset the stream with clyote reset state pipeline. |
| `CLY-SCHEMA-FILE-INVALID` | Bundled JSON schema loader requires a relative file path. | Give the schema file as a relative path inside the directory of the manifest. |
| `CLY-SCHEMA-FILE-MALFORMED` | Bundled schema file must contain valid JSON. | Fix the JSON syntax of the schema file. |
| `CLY-SCHEMA-FILE-OUTSIDE-BUNDLE` | A schema file path must stay inside the directory of the manifest. | Move the schema file into the directory of the manifest, and name it with a relative path inside that directory. |
| `CLY-SCHEMA-FILE-READ` | Bundled JSON schema file could not be read. | Check that the schema file exists and that this process may read it. |
| `CLY-SCHEMA-FILE-TOO-LARGE` | Bundled JSON schema exceeds the 1 MiB limit. | Reduce the schema file to 1 MiB or less, or split it into several files. |
| `CLY-SCHEMA-FILE-UNSUPPORTED` | Bundled JSON schema loader uses unsupported options. | Remove the unsupported option from the declaration of the schema file, and name only its relative path. |
| `invalid_decimal_bounds` | A decimal field has a precision or scale ClickHouse cannot hold. | Use a precision from 1 to 76 and a scale no larger than it. |
| `missing_type` | A field of the schema has no type. | Give the field a type in output.schema. |
| `primary_key_schema_mismatch` | The primary key names a field that the schema does not declare. | Declare the key fields in output.schema. |
| `schema_column_unfillable` | A required column of the table is no longer in the data. | Approve the removal in the drift policy, or make the column optional. |
| `schema_invalid` | The schema of the destination cannot be turned into columns. | Correct output.schema of the Pipeline. |
| `schema_type_conflict` | A column of the table has a type the new data does not fit. | Change the column by hand, or load into a new table. |

## secret

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-SECRET-BACKEND-UNAVAILABLE` | The secret backend cannot be opened, or an env: reference names a variable with no value. | Set the variable named by each env: reference, or fix CLYOTE_LOCAL_SECRETS_FILE. |
| `CLY-SECRET-ENV-RESERVED` | A secret given as env: names a variable that holds a serve token (clyote serve pipeline), which a document may not read. | Reference another variable or a secret manager entry; see docs/reference/cli.md for the four reserved names. |
| `CLY-SECRET-REFERENCE-INVALID` | An entry of secrets is not a reference that can be read under that key. | Write each secret as a reference, such as env:NAME, under its config field name. The message says what is wrong with this one. |
| `CLY-SECRET-REFERENCE-NOT-ALLOWED` | A document names a secret of a store that is not among the references the server was given with --secret-ref, so it is not read. | Start clyote mcp with --secret-ref and that reference, once for each secret of a store a document may read. |
| `CLY-SECRET-REFERENCE-REQUIRED` | A credential must be a reference under secrets. | Name each credential field under secrets, as a reference such as env:NAME, and not as a plain value. |
| `CLY-SECRET-WRITER-UNAVAILABLE` | The plan needs coordinated secret rotation, which the local secret backend cannot write. | Use a secret backend that can be written, or rotate the secrets by hand and run again. |
| `secret_unavailable` | A secret of the destination could not be read. | Set the variable the reference names, or check the access to the secret backend. |
| `secrets_unused` | A store was opened that takes no secret, and one was asked of it. | Remove the secret from the destination block, then run again. |

## serve

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-SERVE-AFTER-CYCLE` | The after links of a serve project loop: a pipeline would run after itself, directly or through others. | Break the loop: give one pipeline of the chain its own cadence and remove its after. |
| `CLY-SERVE-AFTER-DEPTH-EXCEEDED` | A chain of after links in a serve project is more than 3 pipelines long behind the pipeline with its own timer. | Shorten the chain: point a later pipeline's after at an earlier one, or give it its own cadence. |
| `CLY-SERVE-AFTER-UNKNOWN` | A pipeline of a serve project names in after a pipeline id the project does not list. | Name the id of another listed pipeline, or list that pipeline. |
| `CLY-SERVE-AUTH-DIGEST-MALFORMED` | A serve token digest (clyote serve pipeline) is not sha256: and 64 lowercase hex digits, so the service refuses to start with exit code 2. | Create it with clyote serve token-digest, the token on standard input, and give its output unchanged: no space, no newline. |
| `CLY-SERVE-AUTH-TOKEN-AND-DIGEST` | The current or the previous serve token is set as a token and as a digest, so clyote serve pipeline refuses to start with exit code 2. | Set one variable per slot: the token, or its digest from clyote serve token-digest. Unset the other. |
| `CLY-SERVE-AUTH-TOKEN-MALFORMED` | A serve token (clyote serve pipeline) holds a space, newline, control byte or non-ASCII character, so no request could match it. | Use at least 32 bytes of printable ASCII with no space or newline: openssl rand -base64 32 with the newline removed by tr -d, stored without a trailing newline. |
| `CLY-SERVE-AUTH-TOKEN-TOO-SHORT` | A serve bearer token (clyote serve pipeline, current or previous) is shorter than 32 bytes, so the service refuses to start with exit code 2. | Use at least 32 bytes of printable ASCII with no space or newline: openssl rand -base64 32 with the newline removed by tr -d, stored without a trailing newline. |
| `CLY-SERVE-BUDGET-GROUP-MISMATCH` | Two pipelines of a serve project share a budget_group but declare different api_budget limits. | Give every source of the group the same api_budget limits, or name another budget_group. |
| `CLY-SERVE-CADENCE-UNSUPPORTED` | A pipeline of a serve project has a schedule that never fires, such as 0 0 31 2 *. | Write a schedule whose day and month come together, such as 0 0 29 2 * for every leap day. |
| `CLY-SERVE-CLASS-INVALID` | A serve project class has an invalid name or a max_concurrent_runs above the process's. | Name the class with lowercase letters, digits, - or _, and cap it at most at limits.max_concurrent_runs. |
| `CLY-SERVE-CLASS-UNKNOWN` | A pipeline of a serve project names a class the project does not declare. | Declare the class under classes, or leave class out for the default class. |
| `CLY-SERVE-LIMITS-INVALID` | Each run's share of the serve project's memory is below 8 times the batch and record sizes together. | Raise limits.memory_bytes, lower limits.max_concurrent_runs, or lower resources.batch_bytes and resources.record_bytes. |
| `CLY-SERVE-LOOP-NOT-STARTED` | clyote serve pipeline did not start: the system refused a thread for a loop of the service, so a pipeline or the webhook listener would never have run. | Raise the limit of processes and threads of the service, or its memory, and start it again. |
| `CLY-SERVE-PIPELINE-DUPLICATE` | Two entries of a serve project name the same pipeline id. | List each pipeline once. |
| `CLY-SERVE-PIPELINE-PIN-MISMATCH` | A pipeline document's SHA-256 differs from the sha256 its serve project entry pins. | Update the entry's sha256 after editing the document, or restore the pinned document. |
| `CLY-SERVE-PROJECT-INVALID` | A serve project is not a mapping with api_version clyote/v1, kind serve and pipelines, or holds another key. | Fix the field at the reported path; see schemas/clyote-serve.schema.json. |
| `CLY-SERVE-TRANSFORM-INVALID` | A serve entry with a stage names a Pipeline document that cannot be read or lacks that stage in its transform key, or clyote validate refused it. | Fix the entry's pipeline and stage, or the diagnostics of clyote validate that follow, which carry the entry's place in their path. |
| `CLY-SERVE-TRANSFORM-MISSING` | A serve project lists an entry with a transform stage, and this clyote cannot run one: it is built without transform and finds no executable for it. | Use a clyote built with the feature transform, which the default build holds; clyote validate only warns, serve refuses. |
| `CLY-SERVE-WEBHOOK-ACTIVE-RUNS` | clyote serve pipeline was started with a webhook stream and --max-active-runs above 1, so it did not start: another run would bind the listener's port. | Start the service with --max-active-runs 1, which is the default. |
| `CLY-SERVE-WEBHOOK-PORT-REQUIRED` | clyote serve pipeline was started with a webhook stream and no --webhook-port, or port 0, so it did not start: the port must stay the same across restarts. | Pass --webhook-port with a fixed port, and --webhook-bind only if the listener must not stay on loopback. |
| `CLY-SERVE-WEBHOOK-STOPPED` | The run holding the webhook listener of clyote serve pipeline could not start, or kept failing, so the service stopped instead of restarting it for ever. | Read the diagnostic code in the service log, fix the cause (the secret, the port or the bind address, the configuration), and start the service again. |
| `envelope_timeout` | The pushed message did not arrive in time. | Send it again. |
| `envelope_too_large` | The pushed message is larger than the server accepts. | Send a smaller message. |
| `run_failed` | The run started by the request failed. | Read the run record or the log of the server. |
| `runtime_unavailable` | This build of the server cannot run the pipeline's destination. | Use a build that has the destination type. |
| `serve_receive_failed` | The server could not receive requests. | Check the address and that the port is free. |
| `serve_rules_invalid` | The rules of the server are not valid. | Correct the rules the message names. |

## settings

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-SETTINGS-INVALID` | A value of settings.yaml, the file of shared defaults beside pipelines/, has a shape that cannot be used. | Fix the value at the reported path; see schemas/clyote-settings.schema.json. |

## sheets

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-SHEETS-DESTINATION-INVALID` | The destination block of a Google Sheets destination is invalid. | Provide spreadsheet_id and valid optional settings in destination.config. |

## snowflake

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-SNOWFLAKE-CONFIG` | The destination block of a Snowflake destination is invalid. | Fix what the message names in destination.config; clyote show destination snowflake lists the values this destination takes. |
| `CLY-SNOWFLAKE-DESTINATION-MISMATCH` | Snowflake destination output identity does not match the selected pipeline. | Use the destination the earlier runs of this pipeline wrote, or a new table prefix for this pipeline. |

## source

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-SOURCE-BUDGET-GROUP-INVALID` | budget_group is not a lowercase name of at most 64 bytes: a letter, then letters, digits, hyphens or underscores. | Write budget_group as a name such as example-api-main. |
| `CLY-SOURCE-BUDGET-GROUP-WITHOUT-BUDGET` | The source names a budget_group but its manifest declares no api_budget, so there is no window to share. | Remove budget_group, or use a manifest that declares an api_budget. |
| `CLY-SOURCE-CDC-COLUMNS-CHANGED` | A MySQL table changed since the saved binlog position, so a row of the log cannot be placed under its columns with certainty. | Run clyote reset state pipeline <pipeline>.<stream> for a new snapshot. |
| `CLY-SOURCE-CDC-LOG-UNREADABLE` | A change of the MySQL binary log could not be read or is not carried as rows, so no position past it was saved. | Run clyote reset state pipeline <pipeline>.<stream> for a new snapshot; keep binlog_format=ROW and the log until Clyote has read it. |
| `CLY-SOURCE-CONFIG-INVALID` | A source-declared configuration validation failed. | Fix the config value the message names so that it satisfies the config_schema of the manifest. |
| `CLY-SOURCE-CURSOR-NEEDS-DATETIME` | The cursor column of an incremental database stream holds dates or times, and the stream does not say cursor_kind: datetime. | Add the line cursor_kind: datetime beside cursor_field in the stream of the Pipeline. |
| `CLY-SOURCE-CURSOR-NEEDS-INCREMENTING` | The cursor column of an incremental database stream holds integers, and the stream says cursor_kind: datetime. | Remove the line cursor_kind: datetime from the stream of the Pipeline. |
| `CLY-SOURCE-CURSOR-NULL` | The cursor column of an incremental database stream holds NULL, and a cursor never reads such a row, so nothing was read. | Read the table whole with sync_mode: full_refresh, or read a view that fills the column, as COALESCE(updated_at, created_at) does, or fill it in the database. |
| `CLY-SOURCE-CURSOR-TYPE-UNSUPPORTED` | The cursor column of an incremental database stream does not exist, or its type cannot be a cursor. | Name an integer, date or timestamp column of the table as cursor_field, or read the table whole. |
| `CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT` | More rows hold one value of the cursor column than a run may read. A run stops only between two values, so it stopped before these rows and skipped none. | Raise the limit the message names (max_records goes up to 1000000), or read a view whose cursor column has fewer rows for each value. |
| `CLY-SOURCE-DEDUPLICATION-REQUIRED` | A source that can deliver a record again needs each selected stream written with a deduplicating mode keyed only on its record column. | Set write_mode to append_deduped for the stream, with the record column as its only primary key. |
| `CLY-SOURCE-DESTINATION-INCOMPATIBLE` | The stream needs a record of files it read or asynchronous jobs it started, and the destination keeps none, or only in a control location it does not name. | As the message says, set control in the destination, or load the stream into another one; clyote list destinations shows the types. |
| `CLY-SOURCE-HTTP` | A source HTTP request failed; the message gives its status, failure category, retry action and attempts. | Read the status, category and attempts in the message: fix the credentials on a 401 or 403, or run again later on a 429 or a 5xx. |
| `CLY-SOURCE-IDENTITY-INVALID` | source_identity must be 1 to 128 ASCII letters, digits, dots, hyphens, underscores, or single slashes, and never a reference to a secret. | Set source_identity to a non-secret operator label of 1 to 128 allowed characters, or omit it. |
| `CLY-SOURCE-LOCK-INVALID` | product.lock is there but cannot be read as a lock file, so no published manifest is read or downloaded and nothing is written. | Restore product.lock from version control; without a copy, delete it and run clyote validate, which writes its lines again. |
| `CLY-SOURCE-NEEDS-PIPELINE` | A source with no Pipeline has only its sample: nothing is loaded. | Add `--sample`, or load it with `clyote run source ID`. |
| `CLY-SOURCE-OFFICIAL-EDITED` | A file of a published manifest is not the published one, or a command would change it, so it is not read or not written. | Keep the change with create source NAME --from official:ID@VERSION and name NAME in the Pipeline, or delete the version's folder to undo it. |
| `CLY-SOURCE-OFFICIAL-MISSING` | A published manifest the Pipeline names is not in the project, and this command does not download it. | Run clyote validate in the project once with a network, then publish the config again if it runs from one. |
| `CLY-SOURCE-OFFICIAL-UNVERSIONED` | A Pipeline names a published source with no version. | Add @ and a version to source.manifest, such as official:ID@0.1.0; clyote list sources shows the published versions. |
| `CLY-SOURCE-PULL-ARGUMENT-INVALID` | A published manifest was asked with an argument that is not <id> or <id>@<x.y.z>, so nothing was fetched. | Write an id, or id@version such as id@0.1.0. The published ids are at https://github.com/clyote/clyote-sources. |
| `CLY-SOURCE-PULL-HASH-MISMATCH` | A file of a published manifest does not match the SHA-256 of the index, or of product.lock, so no file of that version was written. | Retry, or use another mirror; a file that does not verify is never installed. |
| `CLY-SOURCE-PULL-HTTP-STATUS` | The registry of published manifests answered with a status other than 200, so nothing was written. | Check the address in CLYOTE_SOURCES_URL, or that the version is published in the clyote-sources repository, and retry. |
| `CLY-SOURCE-PULL-ID-UNKNOWN` | The index of published manifests has no manifest with the id asked for. | See the ids with `clyote list sources`, or draft one with create source and --url or --from. |
| `CLY-SOURCE-PULL-INDEX-INVALID` | The downloaded index of published manifests is not usable: not JSON, a bad version, digest, date or file, or a version listed twice. | Use a mirror of the clyote-sources repository, or leave CLYOTE_SOURCES_URL unset. |
| `CLY-SOURCE-PULL-MANIFEST-INVALID` | A downloaded published manifest matches the index but does not load, so nothing was written and the manifest is unchanged. | Upgrade Clyote, or pull an older version of the id; the message names the code and location of the first finding. |
| `CLY-SOURCE-PULL-OFFLINE` | The registry of published manifests could not be reached, or was set to plain HTTP for a host that is not this machine, so nothing was written. | Check the network and retry, or set CLYOTE_SOURCES_URL to a mirror reachable over HTTPS. |
| `CLY-SOURCE-PULL-REPLACE-REQUIRED` | A published manifest would replace a different file of the project, and --force was not given. | Run it again with --force; stored cursors are kept. The message names both versions. |
| `CLY-SOURCE-PULL-RESPONSE-TOO-LARGE` | The index or a file of the registry is larger than the program reads (1 MiB and 4 MiB). | Use a mirror of the clyote-sources repository. |
| `CLY-SOURCE-PULL-VERSION-UNKNOWN` | The index lists no such version of the manifest asked for, or no version at all. | Pick one of the versions the message lists, or see https://github.com/clyote/clyote-sources. |
| `CLY-SOURCE-PULL-VERSION-UNSUPPORTED` | The version asked for needs a newer Clyote than this binary, or every version of the id does. | Upgrade Clyote, or pull a version whose min_clyote this binary meets. |
| `CLY-SOURCE-PULL-WRITE-FAILED` | The files of a published manifest could not be written: a link or a file is in the way, the folder is not writable or the disk is full. | Remove what is in the way, or choose another --dir, and run it again. |
| `CLY-SOURCE-READ-OVER-LIMIT` | A table read whole, or one row, is larger than a limit of the run, so the run committed nothing. Another attempt ends the same way. | Raise the limit the message names, or read fewer columns. To read a large table in parts, use sync_mode: incremental and clyote run pipeline NAME --max-runs N. |
| `CLY-SOURCE-TYPE-UNSUPPORTED` | Selected source type is not registered in this build. | Choose a source type this build includes, or install a build that includes the one the pipeline names. |
| `CLY-SOURCE-VERSION-INVALID` | The version of the manifest must be a string. | Write the version of the manifest as a string, for example 1.0.0. |
| `source_adapter_unavailable` | This build or process has no source of the type the pipeline names. | Check the source type, and use a build that has it. |
| `source_execution_failed` | Reading the source failed during the run. | Run sample on the pipeline to see the cause, then run again. |

## spend

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-SPEND-STORE-FAILED` | The store that records billed usage failed, so the run stopped. | Restore the destination control store and check its spend records before retrying. |

## stage

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-STAGE-BELONGS-IN-ORIGIN` | A view Pipeline with a stage reads a Pipeline of the same bundle on the same store, so the stage has two places to be written. | Write the stage in the Pipeline it reads, under its transform or enrich key, and remove the view Pipeline. |
| `CLY-STAGE-CYCLE` | Stages of the Pipeline read each other's outputs in a circle, so none of them can run first. | Make one stage of the circle read a stream of the Pipeline, or the output of a stage that does not read it. |
| `CLY-STAGE-DESTINATION-UNSUPPORTED` | A stage writes or reads a destination of a type it cannot: stages support gcs and local. | Name gcs or local as the stage's destination, and as extract's when the stage reads it, or keep the companion as its own Pipeline. |
| `CLY-STAGE-ID-INVALID` | A stage id is not a valid document id or is a key of the tool's own block, or the tool's key is not a map from stage id to stage. | Use lower-case letters, digits and hyphens, starting with a letter, and not a tool's block key. |
| `CLY-STAGE-ID-TAKEN` | A stage id, or an output id <stage>--<table>, is already the id of a Pipeline, a stage or an output in the same bundle. | Rename one stage; a stage id also names its state. |
| `CLY-STAGE-INPUT-ELSEWHERE` | A stage input is in another store or prefix than the others, names a Pipeline that writes elsewhere, or the source is view or files. | Give what writes a stage's inputs one destination and output.prefix, or name a Pipeline of the bundle or a stage and table written there. |
| `CLY-STAGE-INPUT-INVALID` | A stage input is not stream, stage with table, or pipeline with stream; or it names a stream, stage or table that is not there. | Write stream for what extract reads, stage and table for a stage's output, or pipeline and stream for another Pipeline of the bundle. |
| `CLY-STAGE-INPUT-REQUIRED` | A stage names no input stream, and the Pipeline does not select exactly one for it to default to. | Add inputs (transform stage) or input.stream (enrich stage) to the stage. |
| `CLY-STAGE-INVALID` | A stage is not an object, or holds a key its tool does not define. | Write the stage as a map of the tool's keys; see the stage schema. |
| `CLY-STAGE-NOT-FOUND` | The stage named is not one the pipeline holds. | Name a stage the pipeline holds, or no stage when it holds one; clyote show pipeline prints the stage ids. |
| `CLY-STAGE-OUTPUT-INVALID` | A stage's output block holds a key that is not placement or schema_drift, or a write_mode its stage cannot take, or a value of the wrong type. | Keep placement and schema_drift; write_mode: overwrite needs a transform stage whose inputs are all overwrite streams. |
| `CLY-STAGE-REQUIRED` | The Pipeline holds several stages for this tool and none is named. | Name one as NAME.STAGE, or with `stage` in an MCP call. |
| `CLY-STAGE-TABLE-TAKEN` | Two stages of one kind write a table of the same name, so SQL cannot tell which one is asked for. | Rename the table under outputs of one of the two stages. |
| `ENR-STAGE-REQUIRED` | The pipeline holds no enrich stage, so there is no enrich stage to run. | Add a stage under enrich, or run the pipeline with `clyote run pipeline` without --with-enrich. |

## state

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-STATE-IDENTITY-MISMATCH` | A stream's cursor meaning changed. The run went on from the stored value, or started the stream again, and removed nothing. A new source_identity refuses it. | The warning names the change. Cover the gap: clyote repair pipeline --plan or a lookback. Read again: clyote reset state pipeline, or restore the setting. |
| `CLY-STATE-RESET-CONFIRMATION-REQUIRED` | reset state was not confirmed: --yes is missing and no name was typed back, so nothing was reset. | Pass --yes, or run it at a terminal and type the stream name, or with --start-over the Pipeline name. |
| `CLY-STATE-RESET-SCOPE-INVALID` | reset state was given an empty pipeline name or --stream, so it has no stream to reset. | Name the Pipeline document and the one stream to reset. |
| `CLY-STATE-RESET-START-OVER-NOT-NEEDED` | reset state was given --start-over, but the control records of the Pipeline are where its document points, so nothing was reset. | Leave --start-over out, and name the stream as PIPELINE.STREAM to reset one. |
| `CLY-STATE-RESET-START-OVER-REQUIRED` | reset state of one stream was asked of a Pipeline whose control records are in another place than its document names, so nothing was reset. | Write the control block the refusal names again, or start the whole Pipeline over with --start-over, naming the Pipeline alone. |
| `CLY-STATE-RESET-STREAM-UNKNOWN` | reset state was given a stream the pipeline does not select and holds no state for, or a name that streams of several namespaces share, so nothing was reset. | Use one of the streams the message lists. clyote list streams pipeline shows the ones the pipeline has. |
| `cursor_state_invalid` | The saved cursor of a stream does not fit the Pipeline. | Look at it with show state; reset the stream if the cursor field changed. |
| `lease_expired` | The run lost its hold of the pipeline before it could commit. | Run again. |
| `lease_held` | Another run holds this pipeline. | Wait for it to finish, then run again. |
| `pointer_conflict` | Another run committed while this one worked. | Run again. |
| `pointer_invalid` | The commit record of the pipeline cannot be read. | Do not edit control records; restore them from a backup. |
| `pointer_missing` | The commit record of the pipeline is not in the destination. | Check the destination named by the Pipeline, then run again. |
| `pointer_write_failed` | The commit record could not be written. | Check the destination and its permissions, then run again. |
| `run_identity_conflict` | A run with this id was started before with another configuration. | Run without the old idempotency key. |
| `run_identity_invalid` | The identity of the run is not usable. | Run again with a new idempotency key. |
| `run_receipt_invalid` | The record of the run cannot be written from what was loaded. | Run again; report it if it repeats. |
| `source_schema_observation_invalid` | The record of the columns seen at the source cannot be read. | Run again; report it if it repeats. |

## status

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-STATUS-LIMIT-INVALID` | list runs was given a --limit outside 1 to 100, so it listed nothing. | Pass a --limit from 1 to 100: `clyote list runs pipeline PIPELINE --limit 10`. |
| `CLY-STATUS-RUN-ID-INVALID` | show run was given a run id that is not a UUID, so it looked nothing up. | Pass the id as run prints it: `clyote show run RUN_ID`, with `--pipeline NAME` when there are several pipelines. `clyote list runs pipeline` lists the ids. |
| `CLY-STATUS-RUN-NOT-FOUND` | The destination holds no record of the run for this pipeline, so status exits 1. A run that found nothing new stores no record. | Check the run id and the Pipeline document; a run that reported idle leaves no record to find. |
| `CLY-STATUS-UNAVAILABLE` | status could not read the state of the run: the destination's control state could not be opened or read, or it is not valid. No detail is printed. | Check access to the destination and its credentials, then run status again. |

## storage

| Code | Meaning | Action |
| --- | --- | --- |
| `storage_failed` | Reading or writing the storage of the run failed. | Check storage availability and permissions before retrying. |

## stream

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-STREAM-DESCRIPTOR-INVALID` | Each selected stream requires a non-empty name and optional string namespace. | Give each selected stream a non-empty name and, when it has one, a string namespace. |
| `CLY-STREAM-DUPLICATE` | Stream is selected more than once. | Select each stream once. |
| `CLY-STREAM-DYNAMIC-INSTANCE-MISSING` | A selected stream is not one the manifest generates now, and the manifest generates streams from a list: the instance it came from may have disappeared. | Check the list the manifest reads, then restore the instance or remove the stream from the Pipeline's streams. |
| `CLY-STREAM-LIMIT-EXCEEDED` | A pipeline may select at most 256 streams. | Select at most 256 streams, or split the pipeline into several pipelines. |
| `CLY-STREAM-SELECTION-REQUIRED` | Source execution could not resolve any streams to select. | Select at least one stream, and check that the source declares streams the pipeline can resolve. |
| `CLY-STREAM-UNDECLARED` | Selected stream is not declared in the manifest of the source. | Select a stream the manifest declares; clyote show source <id> lists them. |
| `ENR-STREAM-SCHEMA-MISSING` | An output table has no schema under enrich.<stage>.outputs.<table>.schema. | Declare the table's schema; `clyote show pipeline <name>.<stage>` prints one to copy. |
| `ENR-STREAM-SCHEMA-PROPERTY-UNKNOWN` | A property of a table's schema is neither an input column nor a column an operation or the row produces. | Remove it, or fix the name; `clyote show pipeline <name>.<stage>` lists the columns. |
| `ENR-STREAM-SCHEMA-REQUIRED-NULLABLE` | A table's schema requires a column that the stage can leave empty, so a run would fail on a row after paying for it. | Add "null" to the list of the column's types, or leave schema out to use the one the describe command prints. |
| `ENR-STREAM-SCHEMA-TYPE-MISMATCH` | A table's schema declares a type that cannot hold what is written to the column. | Declare the type the diagnostic names, or leave schema out to use the one the describe command prints. |
| `ENR-STREAM-SCHEMA-UNKNOWN-TABLE` | A table schema is declared for a table that is not an output of the enrich stage. | Remove the schema or add the output under enrich.<stage>.outputs. |
| `ENR-STREAM-UNKNOWN` | The enrich stream is not one of the pipeline's streams. | Name a stream of the pipeline. |

## sync

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-SYNC-DESTINATION-INCOMPATIBLE` | The selected source sync mode is incompatible with this destination operation. | A write mode must fit the sync mode: overwrite needs full_refresh. A files source is always incremental: use append or append_deduped. |
| `CLY-SYNC-MODE-INCOMPATIBLE` | Incremental mode requires a supported cursor in the source stream. | Declare a supported cursor in the source stream, or select full_refresh for it. |
| `CLY-SYNC-MODE-INVALID` | sync_mode must be full_refresh or incremental. | Set sync_mode to full_refresh or incremental. |

## table

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-TABLE-UNKNOWN` | describe names a table that is not an output of the enrich stage. | Use the name of an output table. |

## taxonomy

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-TAXONOMY-ALREADY-APPROVED` | A taxonomy that is already approved was given to approve: a version is approved once. | Edit a draft of the next version and approve that one. |
| `ENR-TAXONOMY-DRAFT` | A taxonomy file is a draft: `clyote enrich` classifies only with an approved taxonomy. | Approve the draft with clyote enrich approve taxonomy pipeline. |
| `ENR-TAXONOMY-EDITED-WITHOUT-VERSION` | The labels of a taxonomy version differ from the label set it was first locked with. | Raise the taxonomy version instead of editing the labels in place, or restore the locked labels. |
| `ENR-TAXONOMY-FILE-UNREADABLE` | A taxonomy file cannot be read. | Fix the path, or check that the file is in the configuration repository. |
| `ENR-TAXONOMY-NAME-MISMATCH` | The approved taxonomy file in the configuration repository has another name than the draft. | Approve into the file of the same taxonomy, or pass the right --out. |
| `ENR-TAXONOMY-NOT-APPROVED-YET` | A smart classification names a taxonomy file that does not exist yet, so its column stays null until one is approved. | Run clyote enrich propose taxonomy pipeline, review the draft and approve it. |
| `ENR-TAXONOMY-OPERATION-UNKNOWN` | The pipeline has no single smart classification the command could act on. | Pass --operation with the name of a classification whose taxonomy is a file. |
| `ENR-TAXONOMY-PROPOSE-FAILED` | The model could not propose a taxonomy, or its answer held no usable label. | Read the detail, check the model settings and run propose again: nothing was written. |
| `ENR-TAXONOMY-SAMPLE-EMPTY` | There is no text to sample for a proposal. | Run the pipeline so its results are cached, or classify an input column. |
| `ENR-TAXONOMY-VERSION-NOT-NEWER` | The approved taxonomy file already holds this version or a newer one. | Propose and approve the next version instead of overwriting one. |
| `ENR-TAXONOMY-WRITE-FAILED` | A taxonomy or backfill file could not be written. | Check the path and its permissions. |

## template

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-TEMPLATE-UNSUPPORTED` | A template uses a name, function, filter, test, method or statement outside the engine's supported set, or reads config without naming a key. | Rewrite the template with the forms in docs/compatibility/template-engine-supported-set.md. |

## token

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-TOKEN-LEDGER-INVALID` | A CLYOTE_TOKEN_* variable holds a value `clyote enrich` cannot read. | Fix the variable the message names: the limit is a positive integer, the period day or month, the ledger a directory or a store address. |
| `ENR-TOKEN-LEDGER-REQUIRED` | CLYOTE_TOKEN_LIMIT is set but CLYOTE_TOKEN_LEDGER is not, so the installation total has nowhere to live. | Set CLYOTE_TOKEN_LEDGER to a directory or a gs://, s3://, az:// or postgres:// address. |
| `ENR-TOKEN-LEDGER-UNREACHABLE` | CLYOTE_TOKEN_LIMIT is set and the token ledger cannot be read or written, so no model call was made. | Restore access to the ledger named by CLYOTE_TOKEN_LEDGER and run again. |
| `ENR-TOKEN-LIMIT-REACHED` | The next model call would pass the stage total (budget.max_tokens) or the installation total (CLYOTE_TOKEN_LIMIT), so no call was made. | Raise the named key or wait for the period to end; the window is published when it completes and paid results are reused from the cache. |
| `ENR-TOKEN-LIMIT-REQUIRED` | The stage sets no budget.max_tokens, so nothing bounds what it may spend. | Set enrich.<stage>.budget.max_tokens, and an optional enrich.<stage>.budget.period (day or month). |

## transform

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-TRANSFORM-CANCELLED` | A transform query was cancelled before any output committed. | Retry the run once the cancellation reason (such as shutdown) clears. |
| `CLY-TRANSFORM-COLUMN-TYPE-UNSUPPORTED` | The schema of an output declares a column as a type that a table column cannot hold, such as an array or an object. | Declare the column as string to keep its JSON text, or leave it out of the SQL and the schema. |
| `CLY-TRANSFORM-DEADLINE-EXCEEDED` | The run deadline left too little time for the next output table, so the run stopped without committing it. | Raise the run deadline. Outputs already committed stay committed, and the next run reads the same window and skips them. |
| `CLY-TRANSFORM-ENGINE-FAILED` | The SQL engine failed for a reason that is not the SQL or the input, so no output was written. | Retry the run; if it repeats, report the code with the pipeline document. |
| `CLY-TRANSFORM-FIELD-ID-INVALID` | A destination table field has no Iceberg field ID, a non-positive or duplicate one, or one in the clyote reserved range. | Give every destination field a unique positive field ID below the clyote reserved range. |
| `CLY-TRANSFORM-INPUT-INVALID` | The SQL reads a relation that is not an input stream, or the transform request or its input batches are malformed. | Read only the pipeline's streams, by stream name, and give each stream one schema. |
| `CLY-TRANSFORM-INPUT-NAME-INVALID` | A stream name is not a lower-case identifier, so a transform cannot read it as a relation. | Rename the stream to letters, digits and underscores, starting with a letter or underscore. |
| `CLY-TRANSFORM-INPUT-NAME-TAKEN` | Two inputs of a `transform` stage would be read under one relation name, so the SQL could not tell them apart. | Give the second input `as: <name>` or read only one of the streams. |
| `CLY-TRANSFORM-INPUT-SCHEMA-UNDECLARED` | clyote validate warning: the input columns are not declared offline, so the SQL was checked for syntax and input names only. | Declare columns on the files stream, or the input complete (properties, additionalProperties: false) in the destination; a clyote-view input cannot be planned. |
| `CLY-TRANSFORM-INVALID` | A transform stage has no outputs mapping, names no output or more than 16, or an output holds an unknown field. | Give the stage outputs: a mapping of 1 to 16 output tables, each with a sql, a primary_key, a schema and an optional order_by field. |
| `CLY-TRANSFORM-LIMIT-EXCEEDED` | The transform input or one output query exceeded its row or memory limit, so it stopped without output. | The result and stderr name the limit. Raise it where it is a Pipeline key or a variable, reduce the input rows, or simplify the SQL. |
| `CLY-TRANSFORM-NON-FINITE-NUMBER` | An output column holds NaN or an infinity, which the destination cannot store; the row would silently lose the value, so the run stopped before any commit. | Make the SQL give a finite number or NULL, for example CASE WHEN isnan(x) THEN NULL ELSE x END. |
| `CLY-TRANSFORM-ORDER-INVALID` | An output's order_by is not one column that its stream schema declares as an integer or a date-time string. | Name one column of the output that its stream schema types as integer, or as string with format date-time, or remove order_by. |
| `CLY-TRANSFORM-ORDER-NOT-IN-OUTPUT` | order_by names a column that the output's SQL result does not have. | Select the order_by column in the output's SQL, or change order_by. |
| `CLY-TRANSFORM-ORDER-TYPE-INVALID` | order_by names an output column whose SQL type is neither an integer nor a timestamp. | Cast the order_by column in the output's SQL to an integer or a timestamp. |
| `CLY-TRANSFORM-OUTPUT-NAME-INVALID` | An output table name is not a lower-case identifier of at most 64 bytes. | Rename the output table to letters, digits and underscores, starting with a letter or underscore. |
| `CLY-TRANSFORM-OUTPUT-PIPELINE-IN-USE` | The pipeline ID of an output run, pipeline--table, is used by another pipeline or marked by another transform, so the run stopped before any commit. | Rename the pipeline or the output table so the joined ID is unique in the control store. |
| `CLY-TRANSFORM-OUTPUT-PIPELINE-INVALID` | The pipeline ID joined with an output table name, as pipeline--table, is not a valid pipeline ID: too long, or a character it does not allow. | Shorten the pipeline ID or the output table name, and use letters, digits, hyphens and underscores. |
| `CLY-TRANSFORM-OUTPUT-RAW-FOLDER-OWNED` | The raw folder of an output belongs to another pipeline, so its run stopped before writing. A new pipeline ID gives the output a new ID. | Set a raw_path of its own in the pipeline's output block, or keep the old pipeline ID. |
| `CLY-TRANSFORM-PRIMARY-KEY-INVALID` | A primary key column is not a distinct name of at most 64 bytes, or is not a property of the output's declared stream schema. | Name distinct columns that the output's stream schema declares. |
| `CLY-TRANSFORM-PRIMARY-KEY-NOT-IN-OUTPUT` | A primary key column is not a column of the output's SQL result. | Select every primary_key column in the output's SQL, under the same name. |
| `CLY-TRANSFORM-PRIMARY-KEY-NULL` | An output has a NULL, or no column, for a primary key column, so a retry could not deduplicate its rows; the run stops before any output commits. | Make the SQL give every row a value for each primary key column of the output, for example with COALESCE or a WHERE filter. |
| `CLY-TRANSFORM-PRIMARY-KEY-REQUIRED` | An output names no primary key, or an empty one, so a retry cannot deduplicate it. | Name the output's primary key in primary_key: a non-empty list of its columns. |
| `CLY-TRANSFORM-REPLACE-INCOMPLETE` | A stage with write_mode overwrite found an input with no committed rows to read, so it stopped before replacing any table. | Run the extraction, so that every input stream is committed, then run the stage again. |
| `CLY-TRANSFORM-RESERVED-COLUMN` | A transform output or destination table uses a reserved _clyote_ control column name, which the writer adds itself. | Rename the column; only the known _clyote_file_* and _clyote_enrich_* columns may pass through. |
| `CLY-TRANSFORM-SCHEMA-MISMATCH` | A transform output does not match its destination table: a column is missing, extra, of another type, or null where the table requires a value. | Make the SQL and the schema name the same columns and types, or remove schema: the columns then come from the SQL. |
| `CLY-TRANSFORM-SQL-INVALID` | The output SQL does not parse, plan or run as one SELECT over the input streams. | Fix the SQL file of the output named in the path. |
| `CLY-TRANSFORM-SQL-PATH-INVALID` | An output sql path is not a relative path to a .sql file without .. segments, backslashes or control characters. | Point sql at a relative .sql file inside the pipeline's directory. |
| `CLY-TRANSFORM-SQL-PLAN` | The SQL of an output parses but does not plan over the input columns: an unknown column or function, or a type error. | Fix the SQL file of the output named in the path; the detail line has the engine's message. |
| `CLY-TRANSFORM-SQL-SYNTAX` | The SQL of an output does not parse as one SELECT statement. | Fix the SQL file of the output named in the path; the detail line has the parser's message. |
| `CLY-TRANSFORM-SQL-UNREADABLE` | The SQL file of an output is missing, is not a regular text file, or is larger than 1 MiB. | Put the SQL file at the path the output names, relative to the Pipeline document. |
| `CLY-TRANSFORM-STAGE-REQUIRED` | A transform stage was asked of a pipeline without a transform stage, so it has nothing to run. | Run the pipeline with clyote run pipeline, or add a transform stage. |
| `CLY-TRANSFORM-STAGE-TIMEOUT` | A transform query ran longer than the time the run's lease leaves it, so the stage stopped before any output committed. | Read fewer origin rows per run, or simplify the SQL, so every query ends well inside the lease. |
| `CLY-TRANSFORM-TARGET-MISSING` | An output table has no destination table schema to check its rows against. | Give the output a schema, or declare the columns of its input, so that the columns can come from the SQL. |
| `CLY-TRANSFORM-WORKER-UNAVAILABLE` | The run clock or cancellation signal has no worker view, so output runs could not share its deadline or its cancellation. | Report the runtime to its owner. The transform is refused before any commit, so nothing was written. |

## type

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-TYPE-NOT-COMPILED` | A document selects a source or destination type that this build leaves out, so it is refused. | Rebuild with the Cargo feature the message names, or select another type. A type that is not available in this release has no such feature. |

## unknown

| Code | Meaning | Action |
| --- | --- | --- |
| `ENR-UNKNOWN-KEY` | A document holds a key it does not define. | Remove the key or fix its spelling. |

## validate

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-VALIDATE-BUNDLE-EMPTY` | There is no pipeline and no manifest to validate here. | Create one with clyote create pipeline or clyote create source, or name a file after clyote validate pipeline or clyote validate source. |

## value

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-VALUE-INVALID` | A value of a Pipeline breaks a rule of the manifest's config_schema; the message names the rule and its bound. | Give the value the rule allows, at the pointer the diagnostic names. |
| `CLY-VALUE-NOT-SECRET` | A Pipeline gives a reference under secrets for a value the manifest does not mark secret: true. | Write the value under config. |
| `CLY-VALUE-REQUIRED` | A Pipeline lacks a value the manifest's config_schema requires. | Add the value under config, or under secrets when the manifest marks it secret: true. |
| `CLY-VALUE-UNKNOWN` | A Pipeline holds a value that the manifest's config_schema does not declare. | Remove the value, or correct its name to one the manifest declares. |

## view

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-VIEW-FIELD-UNKNOWN` | The document of a view source has a field that the type does not accept. | Remove the field at the reported path; a clyote-view document takes only kind, origin and streams. |
| `CLY-VIEW-ORIGIN-INVALID` | The clyote-view origin pipeline, location (bucket or path) or format is missing or invalid. | Set origin to an object with a valid pipeline_id, exactly one of bucket and path, and a format of avro, parquet, csv, orc, or jsonl. |
| `CLY-VIEW-SOURCE-INVALID` | The manifest is not a clyote-view manifest. | Set kind to clyote-view at the top level of the manifest. |
| `CLY-VIEW-STREAM-AMBIGUOUS` | A stage reads a stream by its name, and the Pipeline it reads committed streams of that name under two schemas. | Read each of the two tables from a Pipeline of its own. |
| `CLY-VIEW-STREAM-DUPLICATE` | A clyote-view source selects the same origin stream twice. | Name each origin stream once in the streams list. |
| `CLY-VIEW-STREAM-INVALID` | A clyote-view stream entry is not an object with a valid name. | Give each streams entry an object whose only field is a name of 1 to 512 characters, with no control characters. |
| `CLY-VIEW-STREAMS-INVALID` | A clyote-view source selects no streams or more than 256 streams. | List between 1 and 256 origin streams in the streams field. |

## where

| Code | Meaning | Action |
| --- | --- | --- |
| `CLY-WHERE-INVALID` | A stream's where is not one condition Clyote sends: it holds more than columns, values, comparisons and plain functions. | Write one condition over the stream's columns, with no subquery, statement, comment or placeholder. The message names the rule. |
| `CLY-WHERE-REFUSED-BY-SOURCE` | The database refused a read with the stream's where. | Check the column names and value types in where against the table, and that the account may read them. Then run check. |
| `CLY-WHERE-UNSUPPORTED` | where is on a stream that cannot take it: it does not read a database table, or it reads by change capture. | Remove where. Change capture must see every change, and an API takes its manifest's parameters: filter those with a transform. |
