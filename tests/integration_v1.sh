#!/usr/bin/env bash
# End-to-end test for InfluxDB 1.x sources: real InfluxDB 1.x + VictoriaMetrics containers, run the
# i2vm image against them.
#   tests/integration_v1.sh <i2vm-image> [influxdb-1.x-image] [victoriametrics-image]
#
# Covers: native decoder == influx_inspect export (TSM, tombstones, WAL), DATABASE /
# RETENTION_POLICY selection, inspect for 1.x, migrate with the influx_inspect check, stop after
# N lines + exact resume, offline run with the sequential native check.
set -euo pipefail

IMAGE=${1:?usage: $0 <i2vm-image> [influxdb-1.x-image] [vm-image]}
INFLUX_IMAGE=${2:-influxdb:1.11-alpine}
VM_IMAGE=${3:-victoriametrics/victoria-metrics:latest}
NET=i2vm-test1
HERE=$(cd "$(dirname "$0")" && pwd)
WORK=${WORK:-$(mktemp -d)}
mkdir -p "$WORK/export" "$WORK/export-offline"

cleanup() {
  docker rm -f i2vm-influx1 i2vm-vm1 i2vm-status i2vm-serve i2vm-ram i2vm-memory >/dev/null 2>&1 || true
  docker volume rm i2vm-influx1-data >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker network create "$NET" >/dev/null
docker volume create i2vm-influx1-data >/dev/null

echo "== start InfluxDB ($INFLUX_IMAGE) and VictoriaMetrics ($VM_IMAGE)"
# cold duration 45 s: the cache is snapshotted to TSM files soon after the writes
docker run -d --name i2vm-influx1 --network "$NET" -p 127.0.0.1:18086:8086 \
  -v i2vm-influx1-data:/var/lib/influxdb \
  -e INFLUXDB_DATA_CACHE_SNAPSHOT_WRITE_COLD_DURATION=45s \
  -e INFLUXDB_REPORTING_DISABLED=true \
  "$INFLUX_IMAGE" >/dev/null
docker run -d --name i2vm-vm1 --network "$NET" --network-alias victoriametrics -p 127.0.0.1:18428:8428 \
  "$VM_IMAGE" -retentionPeriod=100y >/dev/null

for _ in $(seq 60); do
  curl -fsS -o /dev/null http://127.0.0.1:18086/ping && break
  sleep 2
done
# InfluxQL via the HTTP API (db=home: needed by DELETE; harmless for CREATE)
q() { curl -fsS -XPOST 'http://127.0.0.1:18086/query?db=home' --data-urlencode "q=$1"; echo; }
q 'CREATE DATABASE home'
# a second retention policy with one point: the database then has two, so DATABASE alone is
# ambiguous and RETENTION_POLICY is required
q 'CREATE RETENTION POLICY "short" ON "home" DURATION 0s REPLICATION 1'

echo "== write test data"
python3 "$HERE/gen_data.py" > "$WORK/data.lp"
wc -l < "$WORK/data.lp"
curl -fsS -XPOST 'http://127.0.0.1:18086/write?db=home&precision=ns' --data-binary @"$WORK/data.lp"
curl -fsS -XPOST 'http://127.0.0.1:18086/write?db=home&rp=short&precision=ns' \
  --data-binary 'other,entity_id=x value=1 1704067200000000000'

echo "== wait until InfluxDB has snapshotted the data to TSM files (cold duration 45 s)"
for _ in $(seq 90); do
  n=$(docker exec i2vm-influx1 sh -c "find /var/lib/influxdb/data/home/autogen -name '*.tsm' | wc -l")
  [ "$n" -gt 0 ] && break
  sleep 2
done
sleep 10   # let the remaining shards snapshot too
docker exec i2vm-influx1 sh -c "find /var/lib/influxdb/data/home/autogen -name '*.tsm' | wc -l"

echo "== delete one day of one measurement -> tombstones on the TSM files"
q "DELETE FROM \"W\" WHERE time >= '2024-02-10T00:00:00Z' AND time < '2024-02-11T00:00:00Z'"
docker exec i2vm-influx1 sh -c "find /var/lib/influxdb/data/home -name '*.tombstone' | wc -l"

echo "== write a batch that stays in the WAL (tricky values, escapes, all types)"
cat > "$WORK/wal.lp" <<'LP'
wal_test,entity_id=x,eq=a\=b float_big=12345678.9,float_small=1.5e-07,float_int=100,neg=-2.5,huge=1e+21,tiny=0.00001,quarter=0.0001 1710460800000000000
wal_test,entity_id=x,eq=a\=b esc\ field=1,comma\,field=2,str="say \"hi\" \\ back",b=true,i=-42i 1710460800000000000
wal_test,entity_id=y\ z f=0.1 1710460860000000000
wal_test,entity_id=y\ z f=0.2 1710460920000000000
LP
curl -fsS -XPOST 'http://127.0.0.1:18086/write?db=home&precision=ns' --data-binary @"$WORK/wal.lp"
docker exec i2vm-influx1 sh -c "find /var/lib/influxdb/wal/home -name '*.wal' -size +0 | wc -l"

# run_i2vm <command> [extra docker run options...]
run_i2vm() {
  local cmd=$1; shift
  docker run --rm --network "$NET" \
    -v i2vm-influx1-data:/var/lib/influxdb:ro \
    -v "$WORK/export:/export" \
    -e DATABASE=home -e RETENTION_POLICY=autogen -e END=2024-04-01T00:00:00Z \
    -e VM_URL=http://victoriametrics:8428 -e VM_DB=home -e UPLOAD_COMPRESSION=zstd \
    -e STATUS_KEEP=false -e CHUNK=month \
    "$@" "$IMAGE" "$cmd"
}

echo "== inspect: databases and retention policies from the folders, offline"
run_i2vm inspect | tee "$WORK/inspect.log"
grep -E "^home +autogen .*2024-01-01T00:00:00Z +2024-03-31T23:45:00Z" "$WORK/inspect.log" \
  || { echo "FAIL: inspect line for home/autogen wrong"; exit 1; }
grep -Eq "^home +short " "$WORK/inspect.log" || { echo "FAIL: inspect misses home/short"; exit 1; }
grep -q "DATABASE=home" "$WORK/inspect.log" || { echo "FAIL: no DATABASE suggestion"; exit 1; }
grep -q "RETENTION_POLICY=autogen" "$WORK/inspect.log" || { echo "FAIL: no RETENTION_POLICY suggestion"; exit 1; }

echo "== two retention policies: DATABASE alone must be refused"
if docker run --rm -v i2vm-influx1-data:/var/lib/influxdb:ro -e DATABASE=home -e VM_URL=http://x:1 \
     "$IMAGE" export > "$WORK/rp.log" 2>&1; then
  echo "FAIL: export without RETENTION_POLICY should fail"; exit 1
fi
grep -q "set RETENTION_POLICY" "$WORK/rp.log" || { echo "FAIL: no hint to set RETENTION_POLICY"; cat "$WORK/rp.log"; exit 1; }

echo "== decoder check: native export must equal influx_inspect export line by line"
for dec in native influxd; do
  mkdir -p "$WORK/exp-$dec"
  docker run --rm \
    -v i2vm-influx1-data:/var/lib/influxdb:ro -v "$WORK/exp-$dec:/export" \
    -e DATABASE=home -e RETENTION_POLICY=autogen \
    -e START=2024-01-01T00:00:00Z -e END=2024-04-01T00:00:00Z \
    -e DECODER=$dec "$IMAGE" export
done
zcat "$WORK"/exp-native/*.lp.gz | sort > "$WORK/native.txt"
# influx_inspect writes comment lines (# DDL / # DML / # CONTEXT) unless -lponly; drop any anyway
zcat "$WORK"/exp-influxd/*.lp.gz | grep -v '^#' | grep -v '^$' | sort > "$WORK/influxd.txt"
grep -c '^wal_test' "$WORK/influxd.txt" | sed 's/^/WAL lines in influx_inspect export: /'
if ! cmp -s "$WORK/native.txt" "$WORK/influxd.txt"; then
  echo "FAIL: native decoder differs from influx_inspect export"
  diff "$WORK/influxd.txt" "$WORK/native.txt" | head -40
  exit 1
fi
echo "decoder output identical: $(wc -l < "$WORK/native.txt") lines"
grep -q '^wal_test' "$WORK/native.txt" || { echo "FAIL: WAL batch missing"; exit 1; }
grep -q '^other' "$WORK/native.txt" && { echo "FAIL: points of the other retention policy exported"; exit 1; }

echo "== migrate with a stop after 5000 lines (test knob) -> exit code 130, resume point stored"
set +e
run_i2vm migrate -e I2VM_TEST_STOP_AFTER_LINES=5000 2>&1 | tee "$WORK/stop.log"
rc=${PIPESTATUS[0]}
set -e
[ "$rc" -eq 130 ] || { echo "FAIL: exit code after stop is $rc, expected 130"; exit 1; }
grep -q '"partial_lines": 5000' "$WORK/export/state.json" || { echo "FAIL: no partial_lines in state.json"; cat "$WORK/export/state.json"; exit 1; }

echo "== resume: continues with line 5001, influx_inspect check in parallel, everything matches"
run_i2vm migrate 2>&1 | tee "$WORK/migrate.log" || {
  echo "== FAIL - non-OK rows:"; grep -v ',OK,' "$WORK/export/compare_report.csv" | head -20; exit 1; }
grep -q 'resuming - the first 5000 lines' "$WORK/migrate.log" || { echo "FAIL: no resume"; exit 1; }
grep -q 'via influx_inspect (parallel)' "$WORK/migrate.log" || { echo "FAIL: check did not run via influx_inspect in parallel"; exit 1; }
grep -q 'all series match' "$WORK/migrate.log" || { echo "FAIL: migration does not match"; exit 1; }
grep -q '"partial_lines"' "$WORK/export/state.json" && { echo "FAIL: partial_lines left in state.json"; exit 1; }
grep -q '"database": "home"' "$WORK/export/state.json" || { echo "FAIL: database not recorded"; exit 1; }

echo "== compare from state.json alone (no DATABASE option)"
docker run --rm --network "$NET" -v i2vm-influx1-data:/var/lib/influxdb:ro -v "$WORK/export:/export" \
  -e VM_URL=http://victoriametrics:8428 -e VM_DB=home "$IMAGE" compare

echo "== offline: InfluxDB stopped, sequential native check, START from the TSM files,"
echo "   upload after each batch and no read-ahead (the non-default paths)"
docker stop i2vm-influx1 >/dev/null
docker run --rm --network "$NET" \
  -v i2vm-influx1-data:/var/lib/influxdb:ro -v "$WORK/export-offline:/export" \
  -e DATABASE=home -e RETENTION_POLICY=autogen -e END=2024-04-01T00:00:00Z \
  -e VM_URL=http://victoriametrics:8428 -e VM_DB=offline -e CHECK=native -e PARALLEL_CHECK=false \
  -e STATUS_KEEP=false -e PIPELINE=false -e READ_AHEAD=0 \
  "$IMAGE" migrate 2>&1 | tee "$WORK/offline.log"
grep -q "oldest point in TSM files: 2024-01-01T00:00:00Z" "$WORK/offline.log" \
  || { echo "FAIL: START not detected from TSM files"; exit 1; }
grep -q "all series match" "$WORK/offline.log" || { echo "FAIL: offline migration does not match"; exit 1; }
grep -q "via native decoder)" "$WORK/offline.log" || { echo "FAIL: sequential native check not used"; exit 1; }
grep -q "after each batch; read-ahead: off" "$WORK/offline.log" || { echo "FAIL: PIPELINE=false / READ_AHEAD=0 not applied"; exit 1; }
echo "== no WAL folder (only data/ was copied), and an exporter that fails"
mkdir -p "$WORK/nowal" "$WORK/export-nowal"
docker run --rm --entrypoint cp -v i2vm-influx1-data:/from:ro -v "$WORK/nowal:/to" "$IMAGE" -r /from/data /to/
nowal() {
  docker run --rm --network "$NET" -v "$WORK/nowal:/source:ro" -v "$WORK/export-nowal:/export" \
    -e DATABASE=home -e RETENTION_POLICY=autogen -e END=2024-04-01T00:00:00Z \
    -e VM_URL=http://victoriametrics:8428 -e VM_DB=nowal -e STATUS_KEEP=false "$@" "$IMAGE" migrate > "$WORK/nowal.log" 2>&1
}
printf '#!/bin/sh\necho "broken on purpose" >&2\nexit 1\n' > "$WORK/broken-inspect"; chmod 755 "$WORK/broken-inspect"
nowal -v "$WORK/broken-inspect:/usr/local/bin/influx_inspect:ro" && { echo "FAIL: ran without a check"; exit 1; }
grep -q "broken on purpose" "$WORK/nowal.log" || { echo "FAIL: reason not shown"; cat "$WORK/nowal.log"; exit 1; }
# with the real one it continues where that run ended
nowal || { echo "FAIL: migration without a WAL folder"; tail -20 "$WORK/nowal.log"; exit 1; }
grep -q "all series match" "$WORK/nowal.log" || { echo "FAIL: no WAL folder: does not match"; exit 1; }
grep -q "check: influx_inspect" "$WORK/nowal.log" || { echo "FAIL: not checked by influx_inspect"; exit 1; }

grep -q "while decoding; read-ahead: 8 MiB" "$WORK/migrate.log" || { echo "FAIL: defaults (pipeline, read-ahead) not shown"; exit 1; }

echo "== status page: migrate with the defaults (port 4444, STATUS_KEEP=true): the page stays after the run"
mkdir -p "$WORK/export-status"
docker run -d --name i2vm-status --network "$NET" -p 127.0.0.1:18080:4444 \
  -v i2vm-influx1-data:/var/lib/influxdb:ro -v "$WORK/export-status:/export" \
  -e DATABASE=home -e RETENTION_POLICY=autogen -e END=2024-04-01T00:00:00Z \
  -e VM_URL=http://victoriametrics:8428 -e VM_DB=status -e CHECK=native \
  "$IMAGE" migrate >/dev/null
phase=""
for _ in $(seq 90); do
  phase=$(curl -fsS http://127.0.0.1:18080/api/status 2>/dev/null \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["phase"])' 2>/dev/null || true)
  [ "$phase" = finished ] && break
  sleep 2
done
[ "$phase" = finished ] || { echo "FAIL: status page never reported finished (last: $phase)"; docker logs i2vm-status | tail -20; exit 1; }
curl -fsS http://127.0.0.1:18080/ > "$WORK/page.html"
grep -q '<title>i2vm status</title>' "$WORK/page.html" || { echo "FAIL: no status page"; exit 1; }
curl -fsS http://127.0.0.1:18080/api/status > "$WORK/status-live.json"
python3 - "$WORK/status-live.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
def need(cond, msg):
    if not cond:
        print("FAIL:", msg); sys.exit(1)
need(d["source"] == "live", "not served live")
# defaults: one chunk per weekly shard (13 for Jan-Mar 2024)
need(len(d["chunks"]) >= 12 and all(c["state"] == "ok" for c in d["chunks"]), f"chunks: {[c['state'] for c in d['chunks']]}")
need(all("_s" in c["label"] for c in d["chunks"]), f"labels: {[c['label'] for c in d['chunks']]}")
need(d["check"]["total"].get("OK", 0) > 0 and len(d["check"]["total"]) == 1, f"check totals: {d['check']['total']}")
need(d["totals"]["sent"] > 70000, f"sent: {d['totals']['sent']}")
need(d["progress"]["fraction"] == 1.0, f"fraction: {d['progress']['fraction']}")
need(d["config"]["source"]["influx_version"] == 1, "config.source")
need(d["config"]["target"]["vm_db"] == "status", "config.target")
need(len(d["summary"]) > 5, "no summary")
need(len(d["history"]) >= 1, "no samples")
need(d["resources"]["processes"][0]["role"] == "i2vm", "no process data")
need("compare_report.csv" in d["files"], f"files: {d['files']}")
print("live status OK:", d["totals"]["sent"], "lines,", len(d["history"]), "samples")
PY
curl -fsS http://127.0.0.1:18080/files/compare_report.csv > "$WORK/page.csv"
grep -q '^chunk,' "$WORK/page.csv" || { echo "FAIL: report download"; exit 1; }
[ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:18080/files/../state.json)" = 404 ] || { echo "FAIL: path escape"; exit 1; }
[ "$(curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:18080/api/status)" = 405 ] || { echo "FAIL: POST allowed"; exit 1; }
curl -fsS -o "$WORK/bundle.tar.gz" http://127.0.0.1:18080/download/i2vm-export.tar.gz
tar tzf "$WORK/bundle.tar.gz" | tee "$WORK/bundle.txt"
for f in state.json status.json compare_report.csv compare_report.html i2vm.log; do
  grep -qx "i2vm-export/$f" "$WORK/bundle.txt" || { echo "FAIL: $f missing in the download bundle"; exit 1; }
done
echo "-- the finished page fits every screen"
python3 "$(dirname "$0")/page_width.py" http://127.0.0.1:18080/ || { echo "FAIL: the finished page is too wide"; exit 1; }
docker stop -t 20 i2vm-status >/dev/null
rc=$(docker wait i2vm-status 2>/dev/null || docker inspect -f '{{.State.ExitCode}}' i2vm-status)
[ "$rc" = 0 ] || { echo "FAIL: exit code after docker stop with STATUS_KEEP: $rc"; exit 1; }
grep -q '"phase":"finished"' "$WORK/export-status/status.json" || { echo "FAIL: status.json not finished"; exit 1; }

echo "== i2vm serve: the page of the finished run from the folder (mounted read-only)"
docker run -d --name i2vm-serve -p 127.0.0.1:18081:4444 -v "$WORK/export-status:/export:ro" "$IMAGE" serve >/dev/null
for _ in $(seq 20); do curl -fsS -o /dev/null http://127.0.0.1:18081/healthz 2>/dev/null && break; sleep 1; done
curl -fsS http://127.0.0.1:18081/api/status | python3 -c '
import json, sys
d = json.load(sys.stdin)
assert d["source"] == "status.json", d["source"]
assert d["phase"] == "finished", d["phase"]
assert any("all series match" in l for l in d["log"]), "log tail"
print("serve OK")'
docker rm -f i2vm-serve >/dev/null

echo "== no volume: files in RAM, downloadable; a restarted container must not import twice"
docker run -d --name i2vm-ram --network "$NET" -p 127.0.0.1:18082:4444 \
  -v i2vm-influx1-data:/var/lib/influxdb:ro \
  -e DATABASE=home -e RETENTION_POLICY=autogen -e END=2024-04-01T00:00:00Z \
  -e VM_URL=http://victoriametrics:8428 -e VM_DB=ram -e CHECK=native "$IMAGE" migrate >/dev/null
for _ in $(seq 60); do
  curl -fsS http://127.0.0.1:18082/api/status > "$WORK/ram.json" 2>/dev/null && grep -q '"phase":"finished"' "$WORK/ram.json" && break
  sleep 1
done
python3 - "$WORK/ram.json" <<'PY'
import json, re, sys
d = json.load(open(sys.argv[1]))
assert d["phase"] == "finished", d["phase"]
assert d["config"]["export_dir"].startswith("in RAM"), d["config"]["export_dir"]
assert any("No volume is mounted" in w for _, w in d["warnings"]), d["warnings"]
t = d["chunks"][0]["detail"]["started"]
assert re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d[+-]\d\d:\d\d", t), t
PY
curl -fsS http://127.0.0.1:18082/download/i2vm-export.tar.gz | tar tz > "$WORK/ram-bundle.txt"
grep -qx i2vm-export/state.json "$WORK/ram-bundle.txt" || { echo "FAIL: bundle from RAM"; exit 1; }
left=$(docker exec i2vm-ram ls -A /export)
[ "$left" = .i2vm-imported-without-volume ] || { echo "FAIL: files in the container folder: $left"; exit 1; }
docker stop -t 20 i2vm-ram >/dev/null
docker start i2vm-ram >/dev/null
rc=$(docker wait i2vm-ram)
[ "$rc" = 1 ] || { echo "FAIL: restarted container was not refused (exit $rc)"; exit 1; }
docker logs i2vm-ram > "$WORK/ram.log" 2>&1
grep -q "already imported data and was restarted" "$WORK/ram.log" || { echo "FAIL: no restart message"; exit 1; }
docker rm -f i2vm-ram >/dev/null

echo "== no volume and a full RAM disk: the files move to the container's folder between two chunks"
docker run -d --name i2vm-ram --network "$NET" -p 127.0.0.1:18082:4444 \
  -v i2vm-influx1-data:/var/lib/influxdb:ro -e I2VM_TEST_RAM_RELOCATE=1 \
  -e DATABASE=home -e RETENTION_POLICY=autogen -e END=2024-04-01T00:00:00Z \
  -e VM_URL=http://victoriametrics:8428 -e VM_DB=ram2 -e CHECK=native "$IMAGE" migrate >/dev/null
for _ in $(seq 60); do
  curl -fsS http://127.0.0.1:18082/api/status > "$WORK/ram2.json" 2>/dev/null && grep -q '"phase":"finished"' "$WORK/ram2.json" && break
  sleep 1
done
docker exec i2vm-ram ls -A /export | tee "$WORK/moved.txt"
grep -qx state.json "$WORK/moved.txt" || { echo "FAIL: state.json did not move"; exit 1; }
# every chunk's rows are in the one report, from before and after the move
rows=$(docker exec i2vm-ram sh -c "cut -d, -f1 /export/compare_report.csv | sort -u | grep -c _s")
[ "$rows" -ge 12 ] || { echo "FAIL: report has only $rows chunks after the move"; exit 1; }
docker rm -f i2vm-ram >/dev/null

echo "== SOURCE: real 1.x backups (portable and legacy) and loose .tsm files must hold exactly the live data"
. "$HERE/source_checks.sh"
docker start i2vm-influx1 >/dev/null
for _ in $(seq 60); do curl -fsS -o /dev/null http://127.0.0.1:18086/ping 2>/dev/null && break; sleep 2; done
docker exec i2vm-influx1 influxd backup -portable /tmp/bk >/dev/null 2>&1 || { echo "FAIL: influxd backup -portable"; exit 1; }
docker exec i2vm-influx1 influxd backup -database home /tmp/legacy >/dev/null 2>&1 || { echo "FAIL: influxd backup"; exit 1; }
rm -rf "$WORK/bk" "$WORK/legacy"; docker cp i2vm-influx1:/tmp/bk "$WORK/bk" >/dev/null; docker cp i2vm-influx1:/tmp/legacy "$WORK/legacy" >/dev/null
ls "$WORK/bk" "$WORK/legacy" | head -12
docker run --rm -v "$WORK/bk:/source:ro" "$IMAGE" inspect | tee "$WORK/src-inspect.log"
grep -Eq "home +autogen" "$WORK/src-inspect.log" || { echo "FAIL: inspect of the backup"; exit 1; }
same_as_live portable "$WORK/bk" -e DATABASE=home -e RETENTION_POLICY=autogen
same_as_live legacy "$WORK/legacy" -e DATABASE=home -e RETENTION_POLICY=autogen
migrate_source portable "$WORK/bk" -e DATABASE=home -e RETENTION_POLICY=autogen
loose_copy i2vm-influx1 /var/lib/influxdb/data/home/autogen
same_as_live loose1 "$WORK/loose"
odd_files
rm -rf "$WORK/folder"; docker cp i2vm-influx1:/var/lib/influxdb "$WORK/folder" >/dev/null
aside_files "$WORK/folder" data/home/autogen -e DATABASE=home -e RETENTION_POLICY=autogen
echo "== SOURCE: the whole 1.x data folder"
docker run --rm -v i2vm-influx1-data:/source:ro "$IMAGE" inspect > "$WORK/src-folder.log"
grep -Eq "^home +autogen" "$WORK/src-folder.log" || { echo "FAIL: 1.x folder as SOURCE"; exit 1; }

echo "== gaps: START before the oldest point (not at midnight) and months without data must not stop the run"
for chunk in shard month; do
  docker run --rm --network "$NET" -v "$WORK/loose:/source:ro" -e STATUS_KEEP=false -e CHECK=native \
    -e START=2023-10-15T07:30:00Z -e END=2024-07-01T00:00:00Z -e CHUNK=$chunk \
    -e VM_URL=http://victoriametrics:8428 -e "VM_DB=gap_$chunk" "$IMAGE" migrate > "$WORK/gap-$chunk.log" 2>&1 \
    || { echo "FAIL: gap run ($chunk)"; tail -20 "$WORK/gap-$chunk.log"; exit 1; }
  grep -q "all series match" "$WORK/gap-$chunk.log" || { echo "FAIL: gap run ($chunk) does not match"; exit 1; }
  # the last month with data was imported, not only the chunks before the first gap
  grep -Eq "OK   2024-03[^:]*: [1-9]" "$WORK/gap-$chunk.log" || { echo "FAIL: gap run ($chunk) stopped early"; cat "$WORK/gap-$chunk.log"; exit 1; }
done

echo "== memory does not grow with the running time (a paused run, 100 times faster, page open)"
docker run -d --name i2vm-memory --network "$NET" -p 127.0.0.1:18085:4444 -v "$WORK/loose:/source:ro" \
  -e I2VM_TEST_SAMPLE_MS=10 -e SPEED=1 -e CHUNK=day -e CHECK=native \
  -e VM_URL=http://victoriametrics:8428 -e VM_DB=memory "$IMAGE" migrate >/dev/null
for _ in $(seq 50); do
  curl -fsS -X POST -H 'X-I2VM: 1' -d '{"percent":0}' http://127.0.0.1:18085/api/speed && break
  sleep 0.2
done
echo
bash "$(dirname "$0")/memory.sh" http://127.0.0.1:18085 80 60 || { docker logs i2vm-memory | tail -20; exit 1; }
echo "-- the page of a running migration fits every screen"
python3 "$(dirname "$0")/page_width.py" http://127.0.0.1:18085/ || { echo "FAIL: the page is too wide"; exit 1; }
docker rm -f i2vm-memory >/dev/null

echo "== all InfluxDB 1.x integration tests passed"
