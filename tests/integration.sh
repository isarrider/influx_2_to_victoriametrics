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
  docker rm -f i2vm-influx i2vm-vm i2vm-choose >/dev/null 2>&1 || true
  docker volume rm i2vm-influx-data >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

echo "== the image must not declare volumes (Docker would create one with a random name per start)"
VOLS=$(docker image inspect -f '{{json .Config.Volumes}}' "$IMAGE")
case $VOLS in null | '{}') ;; *) echo "FAIL: the image declares volumes: $VOLS"; exit 1 ;; esac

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
grep -E 'VictoriaMetrics holds .* points · .* disk space free' "$WORK/migrate.log"
grep -E 'VictoriaMetrics now +.* points' "$WORK/migrate.log"
grep -E 'size so far: InfluxDB ~.* → VictoriaMetrics' "$WORK/migrate.log"
grep -E 'Size compared' "$WORK/migrate.log"
grep -E 'Gaps in InfluxDB' "$WORK/migrate.log"
cat "$WORK/export/gaps.csv"
grep -q '^kind,from,to,duration,' "$WORK/export/gaps.csv" || { echo "FAIL: no gaps.csv"; exit 1; }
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

echo "== negative test: manipulated points with the same count, sum, first and last"
VMU=http://127.0.0.1:18428
# one series each (of the db that compare looks at, not of the offline test's copy): written back unchanged, two values swapped, one timestamp moved by 1 ms
cat > "$WORK/tamper.py" <<'PY'
import json, sys, time, urllib.parse, urllib.request
vm, work = sys.argv[1:]

def call(path, data=None, **q):
    url = vm + path + ("?" + urllib.parse.urlencode(q) if q else "")
    with urllib.request.urlopen(urllib.request.Request(url, data=data)) as r:
        return r.read().decode()

def selector(m):
    return "{" + ",".join(k + "=" + json.dumps(v, ensure_ascii=False) for k, v in m.items()) + "}"

def points(m):
    """All points of exactly this series, sorted (it may come back in several lines)."""
    out = []
    for l in call("/api/v1/export", start="1600000000", **{"match[]": selector(m)}).splitlines():
        o = json.loads(l)
        if o["metric"] == m:
            out += zip(o["timestamps"], o["values"])
    return sorted(out)

metrics = json.loads(call("/api/v1/series", start="1600000000", **{"match[]": '{db="home_assistant"}'}))["data"]
metrics.sort(key=selector)
jobs = {}
for m in metrics:
    p = points(m)
    # long enough, changing values, room for 1 ms
    if len(jobs) < 3 and len(p) > 500 and len({v for _, v in p}) > 5:
        jobs[["none", "swap", "shift"][len(jobs)]] = (m, p)
assert len(jobs) == 3, f"only {len(jobs)} usable series"
with open(f"{work}/tamper.tsv", "w") as f:
    for what, (m, before) in jobs.items():
        p = [list(x) for x in before]
        i = len(p) // 2
        if what == "swap":
            k = next(k for k in range(i + 1, len(p)) if p[k][1] != p[i][1])
            p[i][1], p[k][1] = p[k][1], p[i][1]
        if what == "shift":
            i = next(i for i in range(i, len(p) - 1) if p[i][0] + 1 < p[i + 1][0])
            p[i][0] += 1
        want = sorted(map(tuple, p))
        assert (want == before) == (what == "none")
        call("/api/v1/admin/tsdb/delete_series", data=b"", **{"match[]": selector(m)})
        for _ in range(60):  # gone?
            if not points(m):
                break
            time.sleep(0.5)
        left = len(points(m))
        line = json.dumps({"metric": m, "timestamps": [t for t, _ in p], "values": [v for _, v in p]})
        call("/api/v1/import", data=line.encode() + b"\n")
        call("/internal/force_flush", data=b"")
        for _ in range(60):
            now = points(m)
            if now == want:
                break
            time.sleep(0.5)
        # the check can only be judged if VictoriaMetrics really holds the manipulated points
        print(f"{what}: {selector(m)}: {len(before)} points, {left} left after the delete, "
              f"{len(now)} after writing back, as manipulated: {now == want}, as before: {now == before}")
        assert now == want, "VictoriaMetrics does not hold the manipulated points"
        f.write(f"{what}\t{m['__name__']}\n")
PY
python3 "$WORK/tamper.py" "$VMU" "$WORK"
run_i2vm compare > "$WORK/tamper.log" 2>&1 || true # state_starts is still missing
grep -v ',OK,' "$WORK/export/compare_report.csv" | grep -v 'MISSING_IN_VM,"state_starts' | tail -n +2 > "$WORK/tamper.csv" || true
cut -c1-330 "$WORK/tamper.csv"
# exactly the two manipulated series, one chunk each, and nothing else
if [ "$(wc -l < "$WORK/tamper.csv")" != 2 ] ||
  [ "$(grep -c ',DIFF_VALUE,' "$WORK/tamper.csv")" != 1 ] ||
  [ "$(grep -c ',DIFF_TIME,' "$WORK/tamper.csv")" != 1 ]; then
  echo "FAIL: expected one DIFF_VALUE and one DIFF_TIME"; cat "$WORK/tamper.tsv" "$WORK/tamper.log"; exit 1
fi
# ... and exactly the manipulated points: two swapped values, one old and one new timestamp
cat "$WORK/export/compare_points.csv"
python3 - "$WORK/export/compare_points.csv" <<'PY'
import collections, csv, sys
by = collections.defaultdict(list)
for r in csv.DictReader(open(sys.argv[1])):
    by[r["series"]].append((r["influxdb"], r["victoriametrics"]))
kinds = sorted(sorted((bool(a), bool(b)) for a, b in v) for v in by.values())
assert kinds == [[(False, True), (True, False)], [(True, True), (True, True)]], by
swapped = next(v for v in by.values() if all(a and b for a, b in v))
assert swapped[0] == swapped[1][::-1], swapped
print("points OK")
PY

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
odd_files
echo "== annotated CSV of a real 'influx query --raw'"
rm -rf "$WORK/csv"; mkdir "$WORK/csv"
docker exec i2vm-influx influx query --raw -o test -t "$TOKEN" \
  'from(bucket: "home_assistant") |> range(start: 2024-01-01T00:00:00Z, stop: 2024-04-01T00:00:00Z)' > "$WORK/csv/query.txt"
same_as_live csv "$WORK/csv"
rm -rf "$WORK/folder"; docker cp i2vm-influx:/var/lib/influxdb2 "$WORK/folder" >/dev/null
aside_files "$WORK/folder" "engine/data/$BUCKET_ID/autogen" -e "BUCKET_ID=$BUCKET_ID"
echo "== SOURCE: the whole 2.x data folder"
# (to a file first: grep -q closes a pipe early, which pipefail counts as an error)
docker run --rm -v i2vm-influx-data:/source:ro "$IMAGE" inspect > "$WORK/src-folder.log"
grep -q "^$BUCKET_ID " "$WORK/src-folder.log" || { echo "FAIL: 2.x folder as SOURCE"; exit 1; }

echo "== no BUCKET_ID: choose in the page, stop halfway, resume from the page in a new container"
mkdir -p "$WORK/export-choose"
choose_up() {  # choose_up [docker options]: start without a bucket, wait until the list is ready
  docker run -d --name i2vm-choose --network "$NET" -p 127.0.0.1:18083:4444 \
    -v i2vm-influx-data:/var/lib/influxdb2:ro -v "$WORK/export-choose:/export" \
    -e VM_URL=http://victoriametrics:8428 "$@" "$IMAGE" >/dev/null
  for _ in $(seq 60); do
    curl -fsS http://127.0.0.1:18083/api/choose > "$WORK/choose.json" 2>/dev/null && grep -q '"state":"ready"' "$WORK/choose.json" && return 0
    sleep 1
  done
  echo "FAIL: the list never got ready"; docker logs i2vm-choose; exit 1
}
api_start() { curl -s -X POST -H 'X-I2VM: 1' -d "$1" http://127.0.0.1:18083/api/start; }
choose_up -e I2VM_TEST_STOP_AFTER_LINES=20000
python3 - "$WORK/choose.json" "$BUCKET_ID" <<'PY'
import json, sys
c = json.load(open(sys.argv[1])); it = {i["key"]: i for i in c["items"]}[sys.argv[2]]
assert it["name"] == "home_assistant", ("name from influxd.bolt", it["name"])
assert it["first"] == "2024-01-01T00:00:00Z" and it["before"] is None and not it["system"], it
assert "W" in [m for m, _ in it["measurements"]], it["measurements"]
assert c["vm"]["reachable"] and "home_assistant" in c["vm"]["dbs"], c["vm"]
print("list OK:", [i["name"] for i in c["items"]])
PY
echo "-- the page with the list fits every screen"
python3 "$(dirname "$0")/page_width.py" http://127.0.0.1:18083/ || { echo "FAIL: the page with the list is too wide"; exit 1; }
[ "$(curl -s -o /dev/null -w '%{http_code}' -X POST -d '{}' http://127.0.0.1:18083/api/start)" = 403 ] || { echo "FAIL: start without the header"; exit 1; }
api_start '{"items":[{"key":"../../etc"}]}' > "$WORK/bad.json"; grep -q unknown "$WORK/bad.json" || { echo "FAIL: unknown key accepted"; exit 1; }
api_start "{\"items\":[{\"key\":\"$BUCKET_ID\",\"vm_db\":\"chosen\",\"end\":\"2024-04-01T00:00:00Z\"}]}" > "$WORK/start.json"
grep -q '"queued":1' "$WORK/start.json" || { echo "FAIL: start"; cat "$WORK/start.json"; exit 1; }
rc=$(docker wait i2vm-choose); [ "$rc" = 130 ] || { echo "FAIL: exit code $rc after the stop"; docker logs i2vm-choose | tail; exit 1; }
docker rm i2vm-choose >/dev/null
choose_up
python3 - "$WORK/choose.json" "$BUCKET_ID" > "$WORK/resume.json" <<'PY'
import json, sys
b = {i["key"]: i for i in json.load(open(sys.argv[1]))["items"]}[sys.argv[2]]["before"]
assert b["phase"] == "stopped" and 0 < b["done"] < b["total"] and b["vm_db"] == "chosen", b
print(json.dumps({"items": [{"key": sys.argv[2], "vm_db": b["vm_db"], "start": b["start"], "end": b["end"]}]}))
PY
api_start "$(cat "$WORK/resume.json")" >/dev/null
for _ in $(seq 120); do
  curl -fsS "http://127.0.0.1:18083/api/status?run=$BUCKET_ID" > "$WORK/chosen.json" 2>/dev/null; grep -Eq '"phase":"(finished|differences|failed)"' "$WORK/chosen.json" && break
  sleep 1
done
docker logs i2vm-choose > "$WORK/choose.log" 2>&1
grep -q "resuming - the first" "$WORK/choose.log" || { echo "FAIL: no resume from the page"; exit 1; }
grep -q "all series match" "$WORK/choose.log" || { echo "FAIL: chosen bucket does not match"; tail -20 "$WORK/choose.log"; exit 1; }
docker stop -t 20 i2vm-choose >/dev/null; docker rm i2vm-choose >/dev/null
echo "== the same bucket with BUCKET_ID later: continues in its folder, nothing is imported twice"
docker run --rm --network "$NET" -v i2vm-influx-data:/var/lib/influxdb2:ro -v "$WORK/export-choose:/export" -e "BUCKET_ID=$BUCKET_ID" \
  -e END=2024-04-01T00:00:00Z -e VM_URL=http://victoriametrics:8428 -e VM_DB=chosen -e STATUS_KEEP=false "$IMAGE" > "$WORK/later.log" 2>&1
grep -q "migrated from the page before" "$WORK/later.log" || { echo "FAIL: folder of the page not used"; exit 1; }
grep -q "lines imported in" "$WORK/later.log" && { echo "FAIL: imported twice"; exit 1; }

echo "== the same data again without the folder: refused, in the page and on the command line"
mv "$WORK/export-choose" "$WORK/export-choose-old"; mkdir "$WORK/export-choose"
choose_up
api_start "{\"items\":[{\"key\":\"$BUCKET_ID\",\"vm_db\":\"chosen\"}]}" > "$WORK/exists.json"
grep -q '"exists":.*home_assistant.*already holds this data' "$WORK/exists.json" || { echo "FAIL: the page does not ask"; cat "$WORK/exists.json"; exit 1; }
grep -q '"runs":\[\]' <<< "$(curl -fsS http://127.0.0.1:18083/api/status)" || { echo "FAIL: something was started"; exit 1; }
docker rm -f i2vm-choose >/dev/null
again() {
  docker run --rm --network "$NET" -v i2vm-influx-data:/var/lib/influxdb2:ro -e "BUCKET_ID=$BUCKET_ID" \
    -e END=2024-04-01T00:00:00Z -e VM_URL=http://victoriametrics:8428 -e VM_DB=chosen -e STATUS_KEEP=false "$@" "$IMAGE" > "$WORK/again.log" 2>&1
}
again && { echo "FAIL: imported twice"; exit 1; }
grep -q "already holds this data" "$WORK/again.log" || { echo "FAIL: no reason given"; cat "$WORK/again.log"; exit 1; }
grep -q "lines imported in" "$WORK/again.log" && { echo "FAIL: imported although refused"; exit 1; }
# on request it does it, and the check finds the duplicates, with the points
again -e ALLOW_EXISTING=true && { echo "FAIL: duplicates not found"; exit 1; }
{ grep -q "DIFF_COUNT" "$WORK/again.log" && grep -q "differing points listed" "$WORK/again.log"; } || { echo "FAIL: duplicates not reported"; tail -30 "$WORK/again.log"; exit 1; }

echo "== Pause and Stop button: ends the run, not the program; continued from the list, without a volume"
docker run -d --name i2vm-choose --network "$NET" -p 127.0.0.1:18083:4444 -v i2vm-influx-data:/var/lib/influxdb2:ro \
  -e VM_URL=http://victoriametrics:8428 -e BATCH_BYTES=1500 -e PIPELINE=false "$IMAGE" >/dev/null
api_stop() { curl -s -X POST -H 'X-I2VM: 1' http://127.0.0.1:18083/api/stop; }
wait_for() {  # wait_for <phase>
  for _ in $(seq 600); do
    curl -fsS "http://127.0.0.1:18083/api/status?run=$BUCKET_ID" > "$WORK/stop.json" 2>/dev/null && grep -q "\"phase\":\"$1\"" "$WORK/stop.json" && return 0
    sleep 0.2
  done
  echo "FAIL: never $1"; docker logs i2vm-choose | tail -30; exit 1
}
for _ in $(seq 60); do
  curl -fsS http://127.0.0.1:18083/api/choose > "$WORK/choose.json" 2>/dev/null && grep -q '"state":"ready"' "$WORK/choose.json" && break
  sleep 1
done
api_stop > "$WORK/stop-idle.json"; grep -q 'nothing is running' "$WORK/stop-idle.json" || { echo "FAIL: stop while idle"; exit 1; }
[ "$(curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:18083/api/stop)" = 403 ] || { echo "FAIL: stop without the header"; exit 1; }
BODY="{\"items\":[{\"key\":\"$BUCKET_ID\",\"vm_db\":\"stopped\",\"end\":\"2024-04-01T00:00:00Z\"}]}"
api_start "$BODY" >/dev/null
for _ in $(seq 100); do
  curl -fsS http://127.0.0.1:18083/api/status > "$WORK/stop.json"
  python3 -c "import json,sys; d=json.load(open(sys.argv[1])); sys.exit(not (d.get('can_stop') and d['totals']['sent'] > 500))" "$WORK/stop.json" && break
  sleep 0.05
done
# the slider: paused means nothing moves, then it goes on
api_speed() { curl -s -X POST -H 'X-I2VM: 1' -d "{\"percent\":$1}" http://127.0.0.1:18083/api/speed; }
sent() { curl -fsS http://127.0.0.1:18083/api/status > "$WORK/speed.json"; python3 -c "import json,sys; print(json.load(open(sys.argv[1]))['totals']['sent'])" "$WORK/speed.json"; }
api_speed 0 >/dev/null; sleep 1; a=$(sent); sleep 2; b=$(sent)
[ "$a" = "$b" ] || { echo "FAIL: not paused ($a -> $b)"; exit 1; }
api_speed 20 | grep '"percent":20' || { echo "FAIL: speed"; exit 1; }
grep -q stopping <<< "$(api_stop)" || { echo "FAIL: stop refused"; exit 1; }
wait_for stopped
[ "$(docker inspect -f '{{.State.Running}}' i2vm-choose)" = true ] || { echo "FAIL: the program ended"; exit 1; }
api_speed 100 >/dev/null
api_start "$BODY" >/dev/null
wait_for finished
docker logs i2vm-choose > "$WORK/stop.log" 2>&1
{ grep -q "stopped in the page" "$WORK/stop.log" && grep -q "all series match" "$WORK/stop.log"; } || { echo "FAIL: stop and continue"; tail -30 "$WORK/stop.log"; exit 1; }
grep -E "stopped after|resuming" "$WORK/stop.log"
docker stop -t 20 i2vm-choose >/dev/null
[ "$(docker inspect -f '{{.State.ExitCode}}' i2vm-choose)" = 0 ] || { echo "FAIL: exit code"; exit 1; }
docker rm i2vm-choose >/dev/null

echo "== EXCLUDE and RENAME: special characters, one series, a series continued by live data"
curl -fsS -X POST "http://127.0.0.1:18428/write?db=renamed" --data-binary \
  ',src=pv\ power,note=a\,\ b\=c power=1 1717200000000000000'
docker run --rm --network "$NET" -v i2vm-influx-data:/var/lib/influxdb2:ro -e "BUCKET_ID=$BUCKET_ID" \
  -e VM_URL=http://victoriametrics:8428 -e VM_DB=renamed -e STATUS_KEEP=false -e EXCLUDE='*_str, state_*' \
  -e RENAME='W_value => power{src="$entity_id",note="a, b=c"}; °C_value{domain="sensor",entity_id="wohnzimmer_temp"} => temp $domain; kWh_value => energy' \
  "$IMAGE" > "$WORK/rename.log" 2>&1 || { echo "FAIL: rename"; tail -30 "$WORK/rename.log"; exit 1; }
{ grep -q "all series match" "$WORK/rename.log" && grep -q "via influxd" "$WORK/rename.log"; } || { echo "FAIL: rename does not match"; exit 1; }
curl -fsS -X POST http://127.0.0.1:18428/internal/force_flush
curl -fsS -G "http://127.0.0.1:18428/api/v1/series?start=1" --data-urlencode 'match[]={db="renamed"}' > "$WORK/renamed.json"
python3 - "$WORK/renamed.json" <<'PY'
import json, sys
s = json.load(open(sys.argv[1]))["data"]
names = sorted(m["__name__"] for m in s)
print(names)
power = [m for m in s if m["__name__"] == "power"]
assert power == [{"__name__": "power", "db": "renamed", "src": "pv power", "note": "a, b=c"}], power  # one series, old and live
assert {"__name__": "temp sensor", "db": "renamed", "domain": "sensor", "entity_id": "wohnzimmer_temp"} in s, s
assert {"__name__": "energy", "db": "renamed", "domain": "sensor", "entity_id": "house_meter"} in s, s
assert not [n for n in names if n.endswith("_str") or n.startswith("state_") or n in ("W_value", "kWh_value")], names
PY

echo "== other data in VictoriaMetrics is not a difference (no db label, check of the own metrics only)"
docker run --rm --network "$NET" -v i2vm-influx-data:/var/lib/influxdb2:ro -e "BUCKET_ID=$BUCKET_ID" \
  -e END=2024-04-01T00:00:00Z -e VM_URL=http://victoriametrics:8428 -e STATUS_KEEP=false "$IMAGE" > "$WORK/nolabel.log" 2>&1 \
  || { echo "FAIL: unlabelled import next to labelled data"; grep -E "DIFF|IN_VM" "$WORK/nolabel.log" | head; exit 1; }

VM_IMAGE="$VM_IMAGE" bash "$HERE/vm2vm.sh" "$IMAGE" "$NET" http://victoriametrics:8428 http://127.0.0.1:18428

echo "== all integration tests passed"
