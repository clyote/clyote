#!/usr/bin/env bash
# Linux cgroup memory gate for the small-instance extraction profile.
#
#   dev/scripts/memory-cgroup-gate.sh pull
#   dev/scripts/memory-cgroup-gate.sh runtime-image
#   dev/scripts/memory-cgroup-gate.sh build
#   dev/scripts/memory-cgroup-gate.sh run LIMIT_MIB [EVIDENCE_DIR]
#
# `pull` fetches the toolchain and runtime images by their pinned references, so the runner holds
# exactly those artifacts. It is the only step that pulls: a tag pulled by another step does not
# provide the digest `run` inspects. `runtime-image` prints the runtime image reference, for a step
# that must start a container from the same image the gate measures.
#
# `build` compiles the workloads in dev/benchmarks/memory/tests (the `gate_*` tests) and the
# production `clyote` binary, with the script the deploy/Dockerfile builds it with
# (deploy/build-binaries.sh: the release build unless GATE_CLYOTE_FEATURES names a feature list),
# after deploy/build-duckdb.sh, in the toolchain image the production deploy/Dockerfile uses, and keeps both. It is the only step that compiles;
# nothing it spends is part of a measurement.
#
# `run` starts every workload of dev/scripts/memory-gate-workloads.tsv in its own container from the
# Debian image of the production runtime (the same release and the same C library as its distroless
# base, with the shell the gate needs) with LIMIT_MIB of memory, no swap, one CPU and a memory-backed
# /tmp, so the memory of the whole process tree and its temporary files counts. A workload whose
# process is `production-binary` runs the shipped `clyote` as a child of its test binary (the
# binary is mounted at /gate/clyote, named by GATE_CLYOTE); the provider it reads from lives in
# the test process, so both are inside the same cgroup. It only collects: for each workload a
# log (the workload's output plus the cgroup's `memory.peak`, `memory.events` and `memory.max`
# read inside the container after it finished) and the exit status and OOM flag Docker
# recorded. clyote-ci memory judges that evidence against the margin and exits
# nonzero on any failure; `run` returns its status.
#
# A workload has a time limit (`time_limit` below). One that is still running when it passes is
# stopped and fails by name, and the run goes on with the others. A container that cannot be removed
# stops the gate: the next workload would run beside it. Before the container of a hung one is removed,
# NAME-PAGES.hang in the evidence says what it looked like: `docker top`, each thread's state,
# name, `wchan` and kernel stack (twice, to tell waiting from spinning), the cgroup's memory and
# pressure files and the open sockets, all read from the host. The output so far is its log. What
# only root can read is read with `sudo -n` where the runner allows it. GATE_WORKLOAD_SECONDS sets
# one limit for every workload.
#
# Evidence goes to EVIDENCE_DIR (default target/memory-gate/evidence-LIMIT_MIB). Needs a GitHub-managed Linux runner with Docker
# and cgroup v2 (a kernel with `memory.peak`, 5.19 or later), Rust, and the toolchain and
# runtime images named below (GATE_TOOLCHAIN_IMAGE, GATE_RUNTIME_IMAGE). Their defaults are the
# digest-pinned references of the deploy/Dockerfile's `builder` and `system` stages, and
# cli/extract/tests/dockerfile_pins.rs fails when they differ; set a variable only for a run
# that must use another image. Only `pull` pulls an image; `run` refuses when the runtime image is missing.
set -euo pipefail

cd "$(dirname "$0")/../.."
repo=$PWD
source dev/scripts/ci-environment.sh
# Refuse before Docker discovery, build, cleanup, or a daemon pipeline.
clyote_require_hosted_linux
toolchain_image=${GATE_TOOLCHAIN_IMAGE:-rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730}
runtime_image=${GATE_RUNTIME_IMAGE:-debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979}
target=target/memory-gate
binary=$target/memory-workloads
clyote=$target/clyote
workloads_table=dev/scripts/memory-gate-workloads.tsv
base_pages=${GATE_PAGES:-40}
[[ $base_pages =~ ^[1-9][0-9]*$ ]] || {
  echo "memory-cgroup-gate: GATE_PAGES must be a positive whole number, not '$base_pages'" >&2
  exit 2
}
[[ ${GATE_WORKLOAD_SECONDS:-1} =~ ^[1-9][0-9]*$ ]] || {
  echo "memory-cgroup-gate: GATE_WORKLOAD_SECONDS must be a positive whole number, not '$GATE_WORKLOAD_SECONDS'" >&2
  exit 2
}

# Scaled workloads run at 1x and 4x GATE_PAGES, to show a longer run does not raise the peak; the
# others run once. The verifier reads the same table.
scaled=() single=()
while IFS=$'\t' read -r name scale _; do
  case $name in '' | '#'*) continue ;; esac
  case $scale in
  scaled) scaled+=("$name") ;;
  single) single+=("$name") ;;
  *) echo "memory-cgroup-gate: bad scale '$scale' for $name in $workloads_table" >&2; exit 2 ;;
  esac
done <"$workloads_table"

die() {
  echo "memory-cgroup-gate: $*" >&2
  exit 2
}

need_docker() {
  command -v docker >/dev/null || die "docker is required"
  docker info >/dev/null 2>&1 || die "the docker daemon is not reachable"
}

pull() {
  need_docker
  local image
  for image in "$toolchain_image" "$runtime_image"; do
    docker pull --quiet "$image" >/dev/null || die "could not pull $image"
    docker image inspect "$image" >/dev/null 2>&1 || die "pulled $image but the daemon does not hold it by that reference"
    echo "pulled $image"
  done
}

build() {
  need_docker
  local ci_bin
  ci_bin=$(dev/scripts/clyote-ci.sh --print-path)
  mkdir -p "$target"
  local cargo_home=${CARGO_HOME:-$HOME/.cargo} mounts=() dir toolchain
  # The image already has this toolchain; naming it stops rustup downloading the components
  # rust-toolchain.toml lists, as the production deploy/Dockerfile does.
  toolchain=$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml)
  [[ -n $toolchain ]] || die "no channel in rust-toolchain.toml"
  for dir in registry git; do
    [[ -d $cargo_home/$dir ]] && mounts+=(-v "$cargo_home/$dir:/usr/local/cargo/$dir")
  done
  docker run --rm -v "$repo:/workspace" ${mounts[@]+"${mounts[@]}"} -w /workspace \
    -e CARGO_TARGET_DIR="/workspace/$target/cargo" -e CARGO_INCREMENTAL=0 \
    -e RUSTUP_TOOLCHAIN="$toolchain" \
    -e CARGO_BUILD_JOBS="${GATE_BUILD_JOBS:-4}" "$toolchain_image" \
    cargo test --locked --release -p clyote-memory-benchmark --test memory --no-run \
    --message-format=json >"$target/build.jsonl"
  "$ci_bin" cargo-executable --target memory --log "$target/build.jsonl" \
    --copy-to "$binary" --workspace-root "$repo"
  echo "built $binary"
  # DuckDB from source, as the Dockerfile's `duckdb` stage compiles it (nothing when the feature
  # list leaves it out).
  docker run --rm -v "$repo:/workspace" -w /workspace \
    -e CLYOTE_FEATURES="${GATE_CLYOTE_FEATURES:-}" "$toolchain_image" bash -ceu '
      apt-get update -qq
      apt-get install -qq -y --no-install-recommends ca-certificates cmake g++ git ninja-build >/dev/null
      deploy/build-duckdb.sh "$1"' _ "/workspace/$target/duckdb" >"$target/build-duckdb.log" 2>&1 ||
    { tail -20 "$target/build-duckdb.log" >&2; die "DuckDB did not build"; }
  # The production binary, built as deploy/Dockerfile builds it.
  docker run --rm -v "$repo:/workspace" ${mounts[@]+"${mounts[@]}"} -w /workspace \
    -e CARGO_TARGET_DIR="/workspace/$target/cargo" -e CARGO_INCREMENTAL=0 \
    -e RUSTUP_TOOLCHAIN="$toolchain" \
    -e CARGO_BUILD_JOBS="${GATE_BUILD_JOBS:-4}" "$toolchain_image" \
    env CLYOTE_FEATURES="${GATE_CLYOTE_FEATURES:-}" DUCKDB_LIB_DIR="/workspace/$target/duckdb" \
    deploy/build-binaries.sh "/workspace/$target/shipped" \
    >"$target/build-clyote.log" 2>&1 ||
    { tail -20 "$target/build-clyote.log" >&2; die "the production binary did not build"; }
  cp "$target/shipped/clyote" "$clyote"
  echo "built $clyote"
}

# Read inside the container once the workload ends, so a workload the kernel killed still
# leaves its cgroup record. $1 is the test name.
# shellcheck disable=SC2016 # expanded by the container's shell, not this one
# The workload's full test name is its table name behind any module path (`gate_shapes::`); a name
# that matches no test, or more than one, is a failure of the gate, not a skipped workload.
inner='
  set +e
  full=$(/gate/workloads --ignored --list 2>/dev/null | sed -n "s/: test\$//p" |
    grep -E "(^|::)$1\$")
  if [ "$(printf %s "$full" | grep -c .)" != 1 ]; then
    echo "gate: workload $1 matches $(printf %s "$full" | grep -c .) tests" >&2
    status=64
  else
    /gate/workloads --ignored --exact "$full" --nocapture --test-threads=1
    status=$?
  fi
  echo "gate-cgroup workload_exit=$status max_bytes=$(cat /sys/fs/cgroup/memory.max)" \
    "peak_bytes=$(cat /sys/fs/cgroup/memory.peak 2>/dev/null || echo na)" \
    "$(awk "{printf \"events_%s=%s \", \$1, \$2}" /sys/fs/cgroup/memory.events)"
  exit $status'

container=
# Removes the workload's container. The name is kept when that fails, so that the gate stops and the
# exit trap tries again.
remove_container() {
  if timeout -k 5 60 docker rm -f "$container" >/dev/null 2>&1; then container=; fi
}
# An interrupted run must not leave its container, and so its memory, behind.
trap '[[ -z $container ]] || remove_container' EXIT

# Seconds one workload may take before the gate calls it hung. In a good run each takes under 10 s,
# except `gate_cli_run_gcs`, which takes about 130 s.
time_limit() {
  local seconds=120
  [[ $1 != gate_cli_run_gcs ]] || seconds=420
  echo "${GATE_WORKLOAD_SECONDS:-$seconds}"
}

# What record_hang reads with. Every read is bounded and may fail: a stuck workload, or a host that
# is short of memory, must not stop the evidence or the gate.
as_root=()

# Runs a command with a time limit, as root where `as_root` says so. The limit goes inside sudo: only
# a timeout that runs as root is sure to be allowed to end a command of root's.
bounded() {
  ${as_root[@]+"${as_root[@]}"} timeout -k 5 "$@"
}

# The content of a file, or that it could not be read.
peek() {
  bounded 10 cat "$1" 2>/dev/null || echo unreadable
}

# A titled section holding what a command printed, or that it failed. The command brings its own
# time limit.
section() {
  echo
  echo "== $1"
  shift
  "$@" 2>&1 || echo "failed with status $?"
}

# Each thread of the processes given: state, processor time used, name, wchan and kernel stack.
hang_threads() {
  local pid task stat
  for pid in "$@"; do
    echo "process $pid: $(peek "/proc/$pid/cmdline" | tr '\0' ' ')"
    for task in /proc/"$pid"/task/[0-9]*; do
      [[ -d $task ]] || continue
      # The fields after the name in parentheses: state first, then user and system ticks.
      stat=$(peek "$task/stat" | sed 's/^.*) //' | awk '{ print "state=" $1 " cpu_ticks=" $12 + $13 }')
      echo "thread ${task##*/} $stat name=$(peek "$task/comm") wchan=$(peek "$task/wchan")"
      echo "  stack:"
      peek "$task/stack" | sed 's/^/    /'
    done
  done
}

# Written while the hung workload still runs.
record_hang() {
  local container=$1 out=$2 seconds=$3 top pid cgroup file pids=()
  as_root=()
  ! timeout 10 sudo -n true >/dev/null 2>&1 || as_root=(sudo -n)
  {
    echo "no result within $seconds s; the output so far is in the log beside this file"
    top=$(timeout 30 docker top "$container" -eo pid,ppid,stat,wchan:32,comm 2>&1) || true
    printf '\n== docker top\n%s\n' "$top"
    for pid in $(awk 'NR > 1 && $1 ~ /^[0-9]+$/ { print $1 }' <<<"$top"); do pids+=("$pid"); done
    section "docker state" timeout -k 5 30 docker inspect -f '{{json .State}}' "$container"
    if ((${#pids[@]} == 0)); then
      pid=$(timeout 30 docker inspect -f '{{.State.Pid}}' "$container" 2>/dev/null) || pid=
      [[ $pid =~ ^[1-9][0-9]*$ ]] && pids=("$pid")
    fi
    if ((${#pids[@]} > 0)); then
      cgroup=$(peek "/proc/${pids[0]}/cgroup" | sed -n 's/^0:://p')
      printf '\n== cgroup %s\n' "${cgroup:-unknown}"
      for file in memory.max memory.current memory.peak memory.events memory.stat memory.pressure \
        cpu.stat cpu.pressure io.pressure pids.current; do
        echo "$file:"
        [[ -z $cgroup ]] || peek "/sys/fs/cgroup$cgroup/$file" | sed 's/^/  /'
      done
      printf '\n== threads\n'
      hang_threads "${pids[@]}"
      # A second look: processor time that moved means it is working or spinning, not waiting.
      sleep 5
      printf '\n== threads 5 s later\n'
      hang_threads "${pids[@]}"
      for pid in "${pids[@]}"; do
        section "open files of process $pid" bounded 30 ls -l "/proc/$pid/fd"
      done
      section "sockets" bounded 30 nsenter -t "${pids[0]}" -n ss -tuanpoe
      for file in tcp tcp6; do
        printf '\n== /proc/net/%s\n' "$file"
        peek "/proc/${pids[0]}/net/$file"
      done
    fi
    section "host memory" timeout -k 5 30 head -5 /proc/meminfo
    printf '\n== kernel log\n'
    bounded 30 dmesg 2>&1 | tail -60 || true
  } >"$out" 2>&1 || true
}

run_workload() {
  local limit=$1 workload=$2 pages=$3 evidence=$4
  local stem="$evidence/$workload-$pages" seconds client deadline oom hung=
  seconds=$(time_limit "$workload")
  container="memory-gate-$$-$workload-$pages"
  docker run --name "$container" --memory "${limit}m" --memory-swap "${limit}m" --cpus 1 \
    --pids-limit 512 --tmpfs /tmp -v "$repo/$binary:/gate/workloads:ro" \
    -v "$repo/$clyote:/gate/clyote:ro" -e GATE_CLYOTE=/gate/clyote \
    -e GATE_PAGES="$pages" -e GATE_LIMIT_MIB="$limit" "$runtime_image" bash -c "$inner" _ "$workload" \
    >"$stem.log" 2>&1 &
  client=$!
  deadline=$((SECONDS + seconds))
  while kill -0 "$client" 2>/dev/null; do
    if ((SECONDS >= deadline)); then
      hung=1
      break
    fi
    sleep 0.2
  done
  if [[ -n $hung ]]; then
    echo "memory-cgroup-gate: $workload at $pages pages gave no result within $seconds s; writing $stem.hang" >&2
    record_hang "$container" "$stem.hang" "$seconds"
    oom=$(timeout 30 docker inspect -f '{{.State.OOMKilled}}' "$container" 2>/dev/null) || oom=
    echo "exit_code=timeout oom_killed=${oom:-unknown} timed_out_after_s=$seconds" >"$stem.docker"
    remove_container
    # The client ends with its container; one that does not is not waited for.
    kill -KILL "$client" 2>/dev/null || true
    wait "$client" 2>/dev/null || true
  else
    wait "$client" || true
    # A container that never started has no record: the verifier then fails that workload.
    docker inspect -f 'exit_code={{.State.ExitCode}} oom_killed={{.State.OOMKilled}}' \
      "$container" >"$stem.docker" 2>/dev/null || echo "exit_code=none oom_killed=unknown" >"$stem.docker"
    remove_container
  fi
  echo "ran $workload at $pages pages: $(cat "$stem.docker")"
  [[ -z $container ]] ||
    die "could not remove the container $container; the gate stops, since the next workload would run beside it"
}

run() {
  local limit=${1:?usage: $0 run LIMIT_MIB [EVIDENCE_DIR]}
  [[ $limit =~ ^[0-9]+$ ]] || die "LIMIT_MIB must be a number"
  need_docker
  [[ -x $binary && -x $clyote ]] || die "no workload or production binary: run '$0 build' first"
  docker image inspect "$runtime_image" >/dev/null 2>&1 ||
    die "missing image $runtime_image: run '$0 pull' first"
  local evidence=${2:-$target/evidence-$limit} workload ci_bin
  ci_bin=$(dev/scripts/clyote-ci.sh --print-path)
  mkdir -p "$evidence"
  rm -f "$evidence"/*.log "$evidence"/*.docker "$evidence"/*.hang "$evidence/summary.json"
  for workload in "${scaled[@]}"; do
    run_workload "$limit" "$workload" "$base_pages" "$evidence"
    run_workload "$limit" "$workload" $((base_pages * 4)) "$evidence"
  done
  for workload in "${single[@]}"; do
    run_workload "$limit" "$workload" "$base_pages" "$evidence"
  done
  "$ci_bin" memory "$evidence" --limit-mib "$limit" \
    --pages "$base_pages" ${GATE_MARGIN_MIB:+--margin-mib "$GATE_MARGIN_MIB"}
}

case ${1:-} in
pull) pull ;;
runtime-image) echo "$runtime_image" ;;
build) build ;;
run) shift && run "$@" ;;
*) die "usage: $0 pull | runtime-image | build | run LIMIT_MIB [EVIDENCE_DIR]" ;;
esac
