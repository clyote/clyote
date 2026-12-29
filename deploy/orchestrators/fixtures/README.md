# Fixtures for the result classifier

Each `*.json` file is one case: the `exit_code`, the text of `stdout` and `stderr` of one `clyote run pipeline --json` process, and the `expected` classification of [`lib/clyote_result.py`](../lib/clyote_result.py). `deploy/orchestrators/tests/test_clyote_result.py` replays them.

**These fixtures are not recorded.** Every file has `"recorded": false`: it was written by hand from the source (`core/runtime/src/result.rs`, `cli/extract/src/commands/run.rs`, `cli/extract/tests/exit_codes.rs`) because the author could not run the binary. The shapes follow the code, but the exact fields, the codes (for example `CLY-EXECUTION-FAILED`) and the place of a failure object (stdout or stderr) were not checked against a real process.

To record a case, run the real binary against a loopback source and a `local` destination, write the exit code and the two streams into the file, set `"recorded": true`, and keep `expected` as the contract says. Replace the hand-written files one case at a time.
