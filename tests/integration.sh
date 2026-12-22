#!/usr/bin/env bash
# End-to-end test: real InfluxDB 2 + VictoriaMetrics containers, run the i2vm image against them.
#   tests/integration.sh <i2vm-image> [influxdb-image] [victoriametrics-image]
set -euo pipefail

IMAGE=${1:?usage: $0 <i2vm-image> [influxdb-image] [vm-image]}
INFLUX_IMAGE=${2:-influxdb:2-alpine}
VM_IMAGE=${3:-victoriametrics/victoria-metrics:latest}
NET=i2vm-test
TOKEN=i2vm-test-token
HERE=$(cd "$(dirname "$0")" && pwd)
WORK=${WORK:-$(mktemp -d)}
mkdir -p "$WORK/export" "$WORK/export-offline"

cleanup() {
  docker rm -f i2vm-influx i2vm-vm >/dev/null 2>&1 || true
  docker volume rm i2vm-influx-data >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker network create "$NET" >/dev/null
docker volume create i2vm-influx-data >/dev/null

echo "== start InfluxDB ($INFLUX_IMAGE) and VictoriaMetrics ($VM_IMAGE)"
docker run -d --name i2vm-influx --network "$NET" --network-alias influxdb \
  -v i2vm-influx-data:/var/lib/influxdb2 \
  -e DOCKER_INFLUXDB_INIT_MODE=setup \
  -e DOCKER_INFLUXDB_INIT_USERNAME=admin \
  -e DOCKER_INFLUXDB_INIT_PASSWORD=adminadmin123 \
  -e DOCKER_INFLUXDB_INIT_ORG=test \
  -e DOCKER_INFLUXDB_INIT_BUCKET=home_assistant \
  -e DOCKER_INFLUXDB_INIT_ADMIN_TOKEN="$TOKEN" \
  -e INFLUXD_STORAGE_CACHE_SNAPSHOT_WRITE_COLD_DURATION=45s \
  "$INFLUX_IMAGE" >/dev/null
docker run -d --name i2vm-vm --network "$NET" --network-alias victoriametrics -p 127.0.0.1:18428:8428 \
  "$VM_IMAGE" -retentionPeriod=100y >/dev/null

for _ in $(seq 60); do
  docker exec i2vm-influx influx ping >/dev/null 2>&1 && \
  docker exec i2vm-influx influx bucket list --token "$TOKEN" --org test 2>/dev/null | grep -q home_assistant && break
  sleep 2
done

echo "== write test data"
python3 "$HERE/gen_data.py" > "$WORK/data.lp"
wc -l < "$WORK/data.lp"
docker exec -i i2vm-influx influx write --bucket home_assistant --org test --token "$TOKEN" \
  --precision ns < "$WORK/data.lp"

BUCKET_ID=$(docker exec i2vm-influx influx bucket list --name home_assistant --org test --token "$TOKEN" \
  --hide-headers | awk '{print $1}')
echo "bucket id: $BUCKET_ID"
echo "== wait until InfluxDB has snapshotted the data to TSM files (cold duration 45 s)"
for _ in $(seq 90); do
  n=$(docker exec i2vm-influx sh -c "find /var/lib/influxdb2/engine/data/$BUCKET_ID -name '*.tsm' | wc -l")
  [ "$n" -gt 0 ] && break
  sleep 2
done
sleep 10   # let the remaining shards snapshot too
docker exec i2vm-influx sh -c "find /var/lib/influxdb2/engine/data/$BUCKET_ID -name '*.tsm' | wc -l"

run_i2vm() {
  docker run --rm --network "$NET" \
    -v i2vm-influx-data:/var/lib/influxdb2:ro \
    -v "$WORK/export:/export" \
    -e BUCKET=home_assistant -e INFLUX_URL=http://influxdb:8086 -e INFLUX_TOKEN="$TOKEN" -e INFLUX_ORG=test \
    -e END=2024-04-01T00:00:00Z \
    -e VM_URL=http://victoriametrics:8428 -e VM_DB=home_assistant -e UPLOAD_COMPRESSION=zstd \
    -e STATUS_KEEP=false -e CHUNK=month \
    "$IMAGE" "$@"
}

echo "== delete one day of one measurement -> tombstones on the TSM files"
docker exec i2vm-influx influx delete --bucket home_assistant --org test --token "$TOKEN" \
  --start 2024-02-10T00:00:00Z --stop 2024-02-11T00:00:00Z --predicate '_measurement="W"'
docker exec i2vm-influx sh -c "find /var/lib/influxdb2/engine/data/$BUCKET_ID -name '*.tombstone' | wc -l"

echo "== write a batch that stays in the WAL (tricky values, escapes, all types)"
cat > "$WORK/wal.lp" <<'LP'
wal_test,entity_id=x,eq=a\=b float_big=12345678.9,float_small=1.5e-07,float_int=100,neg=-2.5,huge=1e+21,tiny=0.00001,quarter=0.0001 1710460800000000000
wal_test,entity_id=x,eq=a\=b esc\ field=1,comma\,field=2,str="say \"hi\" \\ back",b=true,i=-42i,u=7u 1710460800000000000
wal_test,entity_id=y\ z f=0.1 1710460860000000000
wal_test,entity_id=y\ z f=0.2 1710460920000000000
LP
docker exec -i i2vm-influx influx write --bucket home_assistant --org test --token "$TOKEN" --precision ns < "$WORK/wal.lp"
docker exec i2vm-influx sh -c "find /var/lib/influxdb2/engine/wal/$BUCKET_ID -name '*.wal' -size +0 | wc -l"

echo "== decoder check: native export must equal influxd export-lp line by line"
for dec in native influxd; do
  mkdir -p "$WORK/exp-$dec"
  docker run --rm --network "$NET" \
    -v i2vm-influx-data:/var/lib/influxdb2:ro -v "$WORK/exp-$dec:/export" \
    -e BUCKET_ID="$BUCKET_ID" -e START=2024-01-01T00:00:00Z -e END=2024-04-01T00:00:00Z \
    -e DECODER=$dec "$IMAGE" export
done
zcat "$WORK"/exp-native/*.lp.gz | sort > "$WORK/native.txt"
zcat "$WORK"/exp-influxd/*.lp.gz | sort > "$WORK/influxd.txt"
grep -c '^wal_test' "$WORK/influxd.txt" | sed 's/^/WAL lines in influxd export: /'
if ! cmp -s "$WORK/native.txt" "$WORK/influxd.txt"; then
  echo "FAIL: native decoder differs from influxd export-lp"
  diff "$WORK/influxd.txt" "$WORK/native.txt" | head -40
  exit 1
fi
echo "decoder output identical: $(wc -l < "$WORK/native.txt") lines"
grep -q '^wal_test' "$WORK/native.txt" || { echo "FAIL: WAL batch missing"; exit 1; }

echo "== plan against the empty VictoriaMetrics: nothing there yet"
run_i2vm plan | tee "$WORK/plan-before.log"
grep -q '^NOT_IN_VM' "$WORK/plan-before.log" || { echo "FAIL: plan should report NOT_IN_VM"; exit 1; }
grep -q 'END: no overlap' "$WORK/plan-before.log" || { echo "FAIL: plan should see no overlap"; exit 1; }

echo "== migrate (InfluxDB still running, engine mounted read-only, START auto-detected)"
if ! run_i2vm migrate 2>&1 | tee "$WORK/migrate.log"; then
  echo "== FAIL - non-OK rows:"; grep -v ',OK,' "$WORK/export/compare_report.csv" | head -20
  echo "== sample of what VictoriaMetrics stored for these series:"
  curl -fsS http://127.0.0.1:18428/api/v1/export --data-urlencode 'match[]={__name__=~".*_str"}' \
    --data-urlencode 'end=2024-01-01T01:00:00Z' | cut -c1-400
  exit 1
fi

echo "== summary, timings and running-InfluxDB note"
grep -q 'summary of this run' "$WORK/migrate.log" || { echo "FAIL: no summary in log"; exit 1; }
grep -q 'may still be running' "$WORK/migrate.log" || { echo "FAIL: no note about the running InfluxDB"; exit 1; }
grep -E ': done in .* → ' "$WORK/migrate.log" | head -3
grep -E 'VictoriaMetrics growth' "$WORK/migrate.log"
test -s "$WORK/export/i2vm.log" || { echo "FAIL: no i2vm.log in the export dir"; exit 1; }
grep -q '===== .* i2vm ' "$WORK/export/i2vm.log" || { echo "FAIL: no run separator in i2vm.log"; exit 1; }
grep -q '"import_s"' "$WORK/export/state.json" || { echo "FAIL: no import time in state.json"; exit 1; }
grep -q '"started"' "$WORK/export/state.json" || { echo "FAIL: no start time in state.json"; exit 1; }
grep -q '<h2>Summary</h2>' "$WORK/export/compare_report.html" || { echo "FAIL: no summary in HTML report"; exit 1; }
grep -q 'zstd' "$WORK/export/compare_report.html" || { echo "FAIL: summary does not mention zstd upload"; exit 1; }

echo "== live page"
grep -q 'finished' "$WORK/export/progress.html" || { echo "FAIL: progress.html not finished"; exit 1; }
grep -q '<h2>Summary</h2>' "$WORK/export/progress.html" || { echo "FAIL: no summary on progress.html"; exit 1; }
grep -q 'http-equiv="refresh"' "$WORK/export/progress.html" && { echo "FAIL: final page still reloads"; exit 1; }

echo "== plan after the migration: series found with db label, overlap reported"
run_i2vm plan | tee "$WORK/plan-after.log"
grep -q '^MATCH_DB' "$WORK/plan-after.log" || { echo "FAIL: plan should report MATCH_DB"; exit 1; }
grep -q 'VM_DB=home_assistant' "$WORK/plan-after.log" || { echo "FAIL: plan should suggest VM_DB"; exit 1; }
grep -q '  END=' "$WORK/plan-after.log" || { echo "FAIL: plan should suggest END (overlap)"; exit 1; }

echo "== state + report"
cat "$WORK/export/state.json"
echo "series in report: $(($(wc -l < "$WORK/export/compare_report.csv") - 1))"
if grep -qv ',OK,' <(tail -n +2 "$WORK/export/compare_report.csv"); then
  echo "FAIL: report contains non-OK rows"; grep -v ',OK,' "$WORK/export/compare_report.csv"; exit 1
fi

echo "== second run must resume (skip everything) and still match"
run_i2vm migrate 2>&1 | tee "$WORK/rerun.log"
[ "$(grep -c 'already imported' "$WORK/rerun.log")" -eq 3 ] || { echo "FAIL: expected 3 skipped chunks"; exit 1; }

echo "== inspect with API: names, time range from TSM, suggestion"
run_i2vm inspect | tee "$WORK/inspect.log"
grep -E "^$BUCKET_ID +home_assistant .*2024-01-01T00:00:00Z +2024-03-31T23:45:00Z" "$WORK/inspect.log" \
  || { echo "FAIL: inspect line for home_assistant wrong"; exit 1; }
grep -q "BUCKET_ID=$BUCKET_ID" "$WORK/inspect.log" || { echo "FAIL: no BUCKET_ID suggestion"; exit 1; }

echo "== offline: InfluxDB stopped, only the data directory, no API, no START"
docker stop i2vm-influx >/dev/null
run_offline() {
  docker run --rm --network "$NET" \
    -v i2vm-influx-data:/var/lib/influxdb2:ro \
    -v "$WORK/export-offline:/export" \
    -e BUCKET_ID="$BUCKET_ID" -e END=2024-04-01T00:00:00Z \
    -e VM_URL=http://victoriametrics:8428 -e VM_DB=offline \
    -e STATUS_KEEP=false \
    "$IMAGE" "$@"
}
run_offline inspect | tee "$WORK/inspect-offline.log"
grep -q "^$BUCKET_ID " "$WORK/inspect-offline.log" || { echo "FAIL: offline inspect misses bucket"; exit 1; }
run_offline migrate 2>&1 | tee "$WORK/offline.log"
grep -q "oldest point in TSM files: 2024-01-01T00:00:00Z" "$WORK/offline.log" \
  || { echo "FAIL: START not detected from TSM files"; exit 1; }
grep -q "all series match" "$WORK/offline.log" || { echo "FAIL: offline migration does not match"; exit 1; }
grep -q " per shard;" "$WORK/offline.log" || { echo "FAIL: CHUNK=shard is not the default"; exit 1; }
grep -Eq "OK   2024-0[1-3]-[0-9]{2}_s[0-9]+:" "$WORK/offline.log" || { echo "FAIL: no shard chunk labels"; exit 1; }
grep -q "does not accept zstd" "$WORK/offline.log" && { echo "FAIL: a current VM rejected zstd"; exit 1; }

echo "== guard: the shard-filled folder must refuse CHUNK=month (would import twice)"
if docker run --rm --network "$NET" -v i2vm-influx-data:/var/lib/influxdb2:ro -v "$WORK/export-offline:/export" \
     -e BUCKET_ID="$BUCKET_ID" -e END=2024-04-01T00:00:00Z -e VM_URL=http://victoriametrics:8428 -e VM_DB=offline \
     -e CHUNK=month -e STATUS_KEEP=false "$IMAGE" migrate > "$WORK/guard.log" 2>&1; then
  echo "FAIL: CHUNK=month on a shard folder was accepted"; exit 1
fi
grep -q "another CHUNK setting" "$WORK/guard.log" || { echo "FAIL: no CHUNK guard message"; cat "$WORK/guard.log"; exit 1; }
test -s "$WORK/export-offline/compare_report.html" || { echo "FAIL: no HTML report"; exit 1; }

echo "== negative test: delete one series in VM, compare must fail"
curl -fsS -X POST http://127.0.0.1:18428/api/v1/admin/tsdb/delete_series \
  --data-urlencode 'match[]={__name__="state_starts"}'
if run_i2vm compare; then
  echo "FAIL: compare did not detect the deleted series"; exit 1
fi
grep -q 'MISSING_IN_VM,"state_starts' "$WORK/export/compare_report.csv" || { echo "FAIL: MISSING_IN_VM not reported"; exit 1; }

echo "== SOURCE: a real 'influx backup' and loose .tsm files must hold exactly the live data"
. "$HERE/source_checks.sh"
docker start i2vm-influx >/dev/null
for _ in $(seq 60); do docker exec i2vm-influx influx ping >/dev/null 2>&1 && break; sleep 2; done
docker exec i2vm-influx influx backup /tmp/bk -t "$TOKEN" >/dev/null 2>&1 || { echo "FAIL: influx backup"; exit 1; }
docker exec i2vm-influx influx backup /tmp/bkraw --compression none -t "$TOKEN" >/dev/null 2>&1
rm -rf "$WORK/bk" "$WORK/bkraw"; docker cp i2vm-influx:/tmp/bk "$WORK/bk" >/dev/null; docker cp i2vm-influx:/tmp/bkraw "$WORK/bkraw" >/dev/null
ls "$WORK/bk" | head -5
docker run --rm -v "$WORK/bk:/source:ro" "$IMAGE" inspect | tee "$WORK/src-inspect.log"
grep -Eq "$BUCKET_ID +home_assistant +test" "$WORK/src-inspect.log" || { echo "FAIL: inspect of the backup"; exit 1; }
same_as_live backup2 "$WORK/bk" -e BUCKET=home_assistant     # by name, without the API
same_as_live backup2raw "$WORK/bkraw" -e "BUCKET_ID=$BUCKET_ID"
migrate_source backup2 "$WORK/bk"                            # the only non-system bucket: nothing to set
loose_copy i2vm-influx "/var/lib/influxdb2/engine/data/$BUCKET_ID/autogen"
same_as_live loose2 "$WORK/loose"
migrate_source loose2 "$WORK/loose"
echo "== SOURCE: the whole 2.x data folder"
# (to a file first: grep -q closes a pipe early, which pipefail counts as an error)
docker run --rm -v i2vm-influx-data:/source:ro "$IMAGE" inspect > "$WORK/src-folder.log"
grep -q "^$BUCKET_ID " "$WORK/src-folder.log" || { echo "FAIL: 2.x folder as SOURCE"; exit 1; }

echo "== all integration tests passed"
