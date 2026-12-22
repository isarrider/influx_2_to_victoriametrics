# Checks of SOURCE (backups, loose files of any kind), shared by integration.sh and integration_v1.sh.
# Expects: IMAGE, WORK, NET, and $WORK/native.txt = the live data as line protocol.

# loose_copy <container> <folder with the shard folders>: all TSM files and tombstones of a
# running InfluxDB into one flat folder ($WORK/loose), named <shard>-<file>
loose_copy() {
  docker exec "$1" sh -c "rm -rf /tmp/loose; mkdir /tmp/loose; cd $2 && for f in */*.tsm */*.tombstone; do
    [ -e \"\$f\" ] && cp \"\$f\" \"/tmp/loose/\$(echo \"\$f\" | tr / -)\"; done; ls /tmp/loose | wc -l"
  rm -rf "$WORK/loose"
  docker cp "$1:/tmp/loose" "$WORK/loose" >/dev/null
}

# same_as_live <name> <folder> [docker options]: the export from SOURCE - with our decoder and
# with InfluxDB's own exporter - must hold exactly the points of the live data
same_as_live() {
  local name=$1 dir=$2 dec; shift 2
  sort -u "$WORK/native.txt" > "$WORK/live-unique.txt"
  for dec in native influxd; do
    rm -rf "$WORK/src-export"; mkdir -p "$WORK/src-export"
    docker run --rm -v "$dir:/source:ro" -v "$WORK/src-export:/export" \
      -e START=2024-01-01T00:00:00Z -e END=2024-04-01T00:00:00Z -e DECODER=$dec "$@" "$IMAGE" export > "$WORK/src-$name.log" 2>&1 \
      || { echo "FAIL: export from $name ($dec)"; tail -5 "$WORK/src-$name.log"; exit 1; }
    zcat "$WORK"/src-export/*.lp.gz | grep -v '^#' | grep -v '^$' | sort -u > "$WORK/src-$name.txt"
    if ! cmp -s "$WORK/live-unique.txt" "$WORK/src-$name.txt"; then
      echo "FAIL: $name ($dec) differs from the live data"
      diff "$WORK/live-unique.txt" "$WORK/src-$name.txt" | head -20; exit 1
    fi
    [ ! -e "$WORK/src-export/unpacked" ] || { echo "FAIL: work folder not deleted ($name)"; exit 1; }
  done
  echo "$name: identical to the live data ($(wc -l < "$WORK/src-$name.txt") lines)"
}

# migrate_source <name> <folder> [docker options]: a complete migration with the default check
migrate_source() {
  local name=$1 dir=$2; shift 2
  docker run --rm --network "$NET" -v "$dir:/source:ro" -e END=2024-04-01T00:00:00Z \
    -e VM_URL=http://victoriametrics:8428 -e "VM_DB=src_$name" -e STATUS_KEEP=false "$@" \
    "$IMAGE" migrate > "$WORK/src-migrate-$name.log" 2>&1 || { echo "FAIL: migrate from $name"; tail -20 "$WORK/src-migrate-$name.log"; exit 1; }
  grep -q "all series match" "$WORK/src-migrate-$name.log" || { echo "FAIL: $name does not match"; exit 1; }
  grep -Eq "via (influxd|influx_inspect) \(parallel\)" "$WORK/src-migrate-$name.log" || { echo "FAIL: $name: not checked by influxd"; exit 1; }
  echo "$name: migrated, all series match"
}

# odd_files: what is useful is told by the content of a file, not by its name. After loose_copy.
odd_files() {
  echo "== files with the wrong names: *.tsm.bad, a second copy, a cut one, other files"
  local d="$WORK/odd" f n=0
  rm -rf "$d"; mkdir -p "$d/sub"; cp "$WORK"/loose/* "$d/"
  for f in "$d"/*.tsm; do
    n=$((n + 1))
    [ $n = 1 ] && cp "$f" "$d/a copy" && head -c "$(($(stat -c %s "$f") / 2))" "$f" > "$d/cut.tsm"
    mv "$f" "$f.bad"
  done
  echo "just a note" > "$d/notes.txt"
  same_as_live odd "$d"
  grep -q "cut.tsm is not used" "$WORK/src-odd.log" || { echo "FAIL: the cut file is not named"; cat "$WORK/src-odd.log"; exit 1; }
  migrate_source odd "$d"

  echo "== line protocol, gzipped, under any name"
  rm -rf "$WORK/lines"; mkdir "$WORK/lines"; gzip -c "$WORK/native.txt" > "$WORK/lines/export.backup"
  same_as_live lines "$WORK/lines"
  migrate_source lines "$WORK/lines"
}

# aside_files <data folder> <shard folder in it> [docker options]: one TSM file renamed to .bad
# must be imported with the rest, for our decoder and for InfluxDB's exporter; ASIDE=off and
# ASIDE=only must be the two parts of it
aside_files() {
  echo "== ASIDE: a file InfluxDB has set aside in the data folder"
  local dir=$1 shards=$2 bad part; shift 2
  bad=$(find "$dir/$shards" -name '*.tsm' | sort | head -1); mv "$bad" "$bad.bad"
  same_as_live aside "$dir" "$@"
  migrate_source aside "$dir" "$@"
  grep -q "tsm.bad .*recovered completely.*series match" "$WORK/src-migrate-aside.log" || { echo "FAIL: the file is not reported as recovered"; tail -30 "$WORK/src-migrate-aside.log"; exit 1; }
  mkdir "$dir/by hand"; cp "$bad.bad" "$dir/by hand/copy.tsm"
  printf 'left,room=x behind=1 1704067200000000000\n' > "$dir/by hand/export.lp"
  migrate_source aside "$dir" -e VM_DB=src_aside2 "$@"
  grep "Files in the folder" "$WORK/src-migrate-aside.log" | tee "$WORK/left.txt"
  grep -q " 1 copies of .*NOT USED, but with data: by hand/export.lp" "$WORK/left.txt" || { echo "FAIL: the files next to the data are not named"; exit 1; }
  rm -r "$dir/by hand"
  : > "$WORK/src-aside.txt"
  for part in off only; do
    rm -rf "$WORK/src-export"; mkdir -p "$WORK/src-export"
    docker run --rm -v "$dir:/source:ro" -v "$WORK/src-export:/export" -e ASIDE=$part \
      -e START=2024-01-01T00:00:00Z -e END=2024-04-01T00:00:00Z "$@" "$IMAGE" export > "$WORK/src-aside-$part.log" 2>&1 \
      || { echo "FAIL: export with ASIDE=$part"; tail "$WORK/src-aside-$part.log"; exit 1; }
    zcat "$WORK"/src-export/*.lp.gz | grep -v '^#' | grep -v '^$' > "$WORK/src-aside-$part.txt"
    [ -s "$WORK/src-aside-$part.txt" ] || { echo "FAIL: nothing with ASIDE=$part"; exit 1; }
    cat "$WORK/src-aside-$part.txt" >> "$WORK/src-aside.txt"
  done
  docker run --rm -v "$dir:/source:ro" "$IMAGE" inspect > "$WORK/src-aside-inspect.log"
  grep -q "tsm.bad .* yes " "$WORK/src-aside-inspect.log" || { echo "FAIL: inspect does not name the file"; cat "$WORK/src-aside-inspect.log"; exit 1; }
  sort -u "$WORK/native.txt" > "$WORK/live-unique.txt"; sort -u "$WORK/src-aside.txt" > "$WORK/aside-unique.txt"
  cmp -s "$WORK/live-unique.txt" "$WORK/aside-unique.txt" || { echo "FAIL: both parts are not the whole"; diff "$WORK/live-unique.txt" "$WORK/aside-unique.txt" | head; exit 1; }
  echo "aside: $(wc -l < "$WORK/src-aside-off.txt") + $(wc -l < "$WORK/src-aside-only.txt") lines = the live data"
}
