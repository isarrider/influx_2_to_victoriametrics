#!/usr/bin/env bash
# From VictoriaMetrics to VictoriaMetrics, with real containers.
#   tests/vm2vm.sh <i2vm-image> <network> <URL of a VictoriaMetrics with data: from inside, from outside>
set -euo pipefail
IMAGE=$1 NET=$2 SRC=$3 SRC_OUT=$4
NEW=${VM_IMAGE:-victoriametrics/victoria-metrics:latest}
OLD=victoriametrics/victoria-metrics:v1.110.0
W=$(mktemp -d)
cleanup() { docker rm -f i2vm-old i2vm-new i2vm-short >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
docker run -d --name i2vm-old --network "$NET" -p 127.0.0.1:18431:8428 "$OLD" -retentionPeriod=100y >/dev/null
docker run -d --name i2vm-new --network "$NET" -p 127.0.0.1:18432:8428 "$NEW" -retentionPeriod=100y >/dev/null
docker run -d --name i2vm-short --network "$NET" "$NEW" >/dev/null
for p in 18431 18432; do
  for _ in $(seq 60); do curl -fsS "http://127.0.0.1:$p/health" >/dev/null 2>&1 && break; sleep 1; done
done

fail() { echo "FAIL: $1"; tail -25 "$2"; exit 1; }
# copy <log name> <source> <target> [docker options]
copy() {
  local log="$W/$1.log" s=$2 t=$3; shift 3
  docker run --rm --network "$NET" -e "SOURCE_VM_URL=$s" -e "VM_URL=$t" -e STATUS_KEEP=false "$@" "$IMAGE" migrate > "$log" 2>&1
}
# every point as "series time value", sorted
points() {
  curl -fsS -X POST "$1/internal/force_flush"
  curl -fsS -G "$1/api/v1/export" -d start=100000 --data-urlencode "match[]=${2:-{__name__!=\"\"\}}" | python3 -c '
import json, sys
out = []
for l in sys.stdin:
    d = json.loads(l)
    k = json.dumps(d["metric"], sort_keys=True, ensure_ascii=False)
    out += [f"{k} {t} {v!r}" for t, v in zip(d["timestamps"], d["values"])]
print("\n".join(sorted(out)))'
}
same() { cmp -s "$1" "$2" || { echo "FAIL: $3"; diff "$1" "$2" | head -10; exit 1; }; }

echo "== inspect"
docker run --rm --network "$NET" -e "SOURCE_VM_URL=$SRC" "$IMAGE" inspect 2>&1 | tee "$W/inspect.log"
grep -q '^home_assistant .*{db="home_assistant"}' "$W/inspect.log" || fail "inspect does not list the db label" "$W/inspect.log"

echo "== a target that keeps only one month is refused"
if copy short "$SRC" http://i2vm-short:8428; then fail "the short retention period was not noticed" "$W/short.log"; fi
grep -q "only keeps 31 days" "$W/short.log" || fail "no message about the retention period" "$W/short.log"

echo "== newest -> v1.110: a part first, then everything, stopped halfway and continued without the folder"
copy part "$SRC" http://i2vm-old:8428 -e 'SOURCE_MATCH={db="home_assistant",__name__=~"W_.*"}' || fail "copy of a part" "$W/part.log"
if copy stop "$SRC" http://i2vm-old:8428 -e I2VM_TEST_STOP_AFTER_LINES=20000; then fail "not stopped" "$W/stop.log"; fi
copy rest "$SRC" http://i2vm-old:8428 || fail "copy of the rest" "$W/rest.log"
grep -q "comparing first" "$W/rest.log" || fail "the rest did not compare first" "$W/rest.log"
grep -q "all series match" "$W/rest.log" || fail "the rest does not match" "$W/rest.log"
points "$SRC_OUT" > "$W/a.txt"; points http://127.0.0.1:18431 > "$W/b.txt"
[ "$(wc -l < "$W/a.txt")" -gt 50000 ] || { echo "FAIL: too few points in the source"; exit 1; }
same "$W/a.txt" "$W/b.txt" "newest -> v1.110 is not the same"

echo "== v1.110 -> newest"
copy back http://i2vm-old:8428 http://i2vm-new:8428 || fail "v1.110 -> newest" "$W/back.log"
points http://127.0.0.1:18432 > "$W/c.txt"; same "$W/a.txt" "$W/c.txt" "v1.110 -> newest is not the same"
echo "identical: $(wc -l < "$W/a.txt") points"

echo "== a second run adds what came later, and nothing twice"
mkdir "$W/export"; now=$(date +%s)
live() { python3 -c "
for t in range($1, $2):
    print(f'live,id=a v={t % 97} {t}000000000')" | curl -fsS --data-binary @- "http://127.0.0.1:18431/write?db=live"; }
L=(-e 'SOURCE_MATCH={db="live"}' -v "$W/export:/export")
live $((now - 900)) $((now - 300)); copy live1 http://i2vm-old:8428 http://i2vm-new:8428 "${L[@]}" || fail "live 1" "$W/live1.log"
live $((now - 300)) $((now - 60)); copy live2 http://i2vm-old:8428 http://i2vm-new:8428 "${L[@]}" || fail "live 2" "$W/live2.log"
points http://127.0.0.1:18431 '{db="live"}' > "$W/l1.txt"; points http://127.0.0.1:18432 '{db="live"}' > "$W/l2.txt"
same "$W/l1.txt" "$W/l2.txt" "the second run did not complete the data"

echo "== the same export folder with another target: compared and copied again"
copy other http://i2vm-old:8428 http://i2vm-short:8428 "${L[@]}" || fail "another target" "$W/other.log"
grep -q "comparing everything again" "$W/other.log" || fail "the other target was not noticed" "$W/other.log"
grep -Eq "Points copied +[1-9]" "$W/other.log" || fail "nothing was copied to the other target" "$W/other.log"

echo "== odd data: a point alone at the edge of a week, line breaks in names and labels, no name"
python3 -c '
import json
sun = 1736726399000  # 2025-01-12 23:59:59, the last second of a week
def out(m, t): print(json.dumps({"metric": {**m, "db": "odd"}, "values": [k % 7 for k in range(len(t))], "timestamps": t}))
out({"__name__": "edge"}, [sun] + [sun + 1000 + k * 60000 for k in range(8000)])
out({"__name__": "two\nlines", "l": "a\tb\nc\"\\", "x-y": "\x01"}, [sun + k * 1000 for k in range(9)])
out({"x": "no name"}, [sun])' | curl -fsS --data-binary @- http://127.0.0.1:18431/api/v1/import
O=(-e 'SOURCE_MATCH={db="odd"}')
copy odd1 http://i2vm-old:8428 http://i2vm-new:8428 "${O[@]}" -e CHECK=off || fail "odd data without the check" "$W/odd1.log"
grep -q "series without a metric name" "$W/odd1.log" || fail "the series without a name was not reported" "$W/odd1.log"
points http://127.0.0.1:18431 '{db="odd",__name__!=""}' > "$W/o1.txt"; points http://127.0.0.1:18432 '{db="odd"}' > "$W/o2.txt"
[ "$(wc -l < "$W/o1.txt")" = 8010 ] || { echo "FAIL: the odd data is not in the source"; exit 1; }
same "$W/o1.txt" "$W/o2.txt" "the odd data is not the same"
copy odd2 http://i2vm-old:8428 http://i2vm-new:8428 "${O[@]}" || fail "odd data, checked" "$W/odd2.log"
grep -Eq "Points copied +0 " "$W/odd2.log" || fail "the odd data was copied twice" "$W/odd2.log"

echo "== rename inside one VictoriaMetrics, with a new db label"
copy rename http://i2vm-new:8428 http://i2vm-new:8428 -e SOURCE_MATCH=live_v -e VM_DB=other -e 'RENAME=live_v => new name' || fail "rename" "$W/rename.log"
points http://127.0.0.1:18432 '{db="other"}' > "$W/r.txt"
sed 's/"live_v"/"new name"/; s/"db": "live"/"db": "other"/' "$W/l1.txt" | sort > "$W/r0.txt"; sort -o "$W/r.txt" "$W/r.txt"
same "$W/r0.txt" "$W/r.txt" "the renamed series is not the same"

echo "== foreign points in the target: refused, nothing copied"
curl -fsS --data-binary "live,id=a v=5 $((now - 800))500000000" "http://127.0.0.1:18432/write?db=third"
if copy foreign http://i2vm-old:8428 http://i2vm-new:8428 -e 'SOURCE_MATCH={db="live"}' -e VM_DB=third; then fail "foreign points were not noticed" "$W/foreign.log"; fi
grep -q "already have other data" "$W/foreign.log" || fail "no message about the foreign points" "$W/foreign.log"
[ "$(points http://127.0.0.1:18432 '{db="third"}' | wc -l)" = 1 ] || { echo "FAIL: something was copied"; exit 1; }
rm -rf "$W" 2>/dev/null || true
echo "== VictoriaMetrics to VictoriaMetrics: passed"
