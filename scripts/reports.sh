#!/usr/bin/env bash
# Regenerate the test-derived reports under reports/: protocol.json (gate G2),
# storage-recovery.json (gate G3, storage part), core.json (determinism and crash
# durability of the single-node core) and sim.json (gate G3: the cluster simulator's
# campaign, planted bugs and determinism). The matrix report is written by
# scripts/matrix.sh and scripts/cluster.sh. Every number in the README must come
# from one of these files.
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
mkdir -p reports
export RINGLOG_REPORT_DIR="$REPO_ROOT/reports"
export RINGLOG_GIT_COMMIT="$(git rev-parse HEAD)"
export RINGLOG_GIT_DIRTY="$([ -n "$(git status --porcelain -- . ':!reports' ':!conformance/skips.json')" ] && echo true || echo false)"
export RINGLOG_RECOVERY_SCALE="${RINGLOG_RECOVERY_SCALE:-10}"
export RINGLOG_COMMAND="scripts/reports.sh (RINGLOG_RECOVERY_SCALE=$RINGLOG_RECOVERY_SCALE)"
if [ -n "${RINGLOG_TEST_TMP:-}" ]; then
  mkdir -p "$RINGLOG_TEST_TMP"
  export TMP="$RINGLOG_TEST_TMP" TEMP="$RINGLOG_TEST_TMP" TMPDIR="$RINGLOG_TEST_TMP"
fi
rm -f reports/protocol.json reports/storage-recovery.json reports/core.json reports/sim.json
go test -count=1 ./kmsg ./internal/record ./internal/core
go test -count=1 -timeout 60m -run 'Recovery' ./internal/storage
# Gate G3, simulator: the campaign (10,000 seeds of each profile), every planted bug
# over the first seeds of the same sequence, and whole-cluster determinism. At most
# four runs in parallel, at low priority: this takes a couple of hours on the
# development laptop and must not get in its owner's way.
export RINGLOG_SIM_SEEDS="${RINGLOG_SIM_SEEDS:-10000}"
export RINGLOG_SIM_PLANT_SEEDS="${RINGLOG_SIM_PLANT_SEEDS:-500}"
export RINGLOG_SIM_DET_SEEDS="${RINGLOG_SIM_DET_SEEDS:-100}"
export RINGLOG_SIM_JOBS="${RINGLOG_SIM_JOBS:-4}"
export RINGLOG_COMMAND="$RINGLOG_COMMAND; simulator: $RINGLOG_SIM_SEEDS seeds per profile, planted bugs over $RINGLOG_SIM_PLANT_SEEDS, $RINGLOG_SIM_JOBS jobs"
EXE=""; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXE=".exe";; esac
mkdir -p "$RINGLOG_DATA/bin"
go test -c -o "$RINGLOG_DATA/bin/sim.test$EXE" ./internal/sim
nice -n 19 "$RINGLOG_DATA/bin/sim.test$EXE" -test.timeout 600m -test.v -test.run 'TestCampaign|TestPlantedBugs|TestClusterDeterminism' | grep -v '^=== '
ls -la reports
