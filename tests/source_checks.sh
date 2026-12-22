# Checks of SOURCE (backups, loose .tsm files), shared by integration.sh and integration_v1.sh.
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
  grep -q "via influxd (parallel)" "$WORK/src-migrate-$name.log" || { echo "FAIL: $name: not checked by influxd"; exit 1; }
  echo "$name: migrated, all series match"
}
