# influx_2_victoriametrics

Migrate historical data from **InfluxDB 2.x or 1.x** to **VictoriaMetrics**, and **verify it series by series** afterwards.

`vmctl` only supports InfluxDB 1.x (through its query API), and the existing InfluxDB 2.x scripts query through Flux and rebuild the line protocol themselves, which goes wrong with string fields, escaping and series that have different tag sets. This tool reads InfluxDB's files directly instead - both versions use the same storage engine - so it works without a running InfluxDB. `migrate` works chunk by chunk (one per InfluxDB shard file by default, usually a week):

1. **import**: i2vm's own decoder reads the TSM files (plus WAL and tombstones) and streams the points as line protocol straight to VictoriaMetrics' `/write`. That's the same endpoint your live writers use, so backfilled and live series get identical names and labels. No temp files, batched, with retries.
2. **check**: for every series of the chunk, it reads all points back from VictoriaMetrics (`/api/v1/export`) and compares count, sum, first and last timestamp, and **for every hour a fingerprint of all timestamps and of all values** (see [What the check proves](#what-the-check-proves)) against InfluxDB's own exporter, streamed: **`influxd inspect export-lp`** (2.x) or **`influx_inspect export`** (1.x). Because the reference is independent code, both a decoder bug and a lost import would show up. The reference is read **while the chunk is imported**, so the disk serves each block once (see [Speed](#speed)).
3. **stop**: the first chunk with differences stops the run (exit code 1). The CSV report and a static HTML page show what differs.

Plus **inspect**: lists the buckets (2.x) or databases and retention policies (1.x) in a data directory with size and time range, read straight from the TSM files, so it works without a running InfluxDB.

Progress is kept in `state.json`: an interrupted run resumes where it stopped, and a chunk is never imported twice. **Ctrl+C or `docker stop` end it cleanly**, and the next run continues with the exact next line (see [Stopping and resuming](#stopping-and-resuming)).

The 1.0 flow (export to `.lp.gz` files with `influxd`, then import, then compare) is still there with `DECODER=influxd`.

**Another VictoriaMetrics can be the source, too**: copy all or some of its data to a new one, rename series on the way, with the same check. See [From VictoriaMetrics to VictoriaMetrics](#from-victoriametrics-to-victoriametrics).

Everything runs in one small Docker image (Alpine) with `influxd` from the official `influxdb:2-alpine` image and `influx_inspect` from the official `influxdb:1.11-alpine` image. It declares no volumes, so Docker does not create any with random names. The tool itself is a single static Rust binary (`i2vm`, a few MB), so it needs little memory and CPU even on a small SBC (see [Resources](#resources)).

## Quick start

Mount the InfluxDB data, say where VictoriaMetrics is, and choose the rest in the browser:

```bash
docker run --rm -it -p 4444:4444 \
  -v influxdb2-data:/var/lib/influxdb2:ro \
  -v i2vm-export:/export \
  -e VM_URL=http://victoriametrics:8428 \
  ghcr.io/isarrider/influx_2_victoriametrics:latest
# open http://<host>:4444/
```

i2vm looks through the data and lists every bucket (1.x: database and retention policy) with its name, size, time range and measurements. Tick what you want, set the **db label** and the time range if needed, and press **Start**. See [Choosing in the page](#choosing-in-the-page).

If you prefer to give everything on the command line, e.g. for a script, set `BUCKET_ID` or `DATABASE`; then it starts at once:

```bash
docker run --rm --network <your-docker-network> \
  -v influxdb2-data:/var/lib/influxdb2:ro \
  -v "$PWD/export:/export" \
  -e BUCKET=home_assistant \
  -e INFLUX_URL=http://influxdb:8086 \
  -e INFLUX_TOKEN=<token> \
  -e END=2026-11-01T00:00:00Z \
  -e VM_URL=http://victoriametrics:8428 \
  -e VM_DB=home_assistant \
  -p 4444:4444 \
  ghcr.io/isarrider/influx_2_victoriametrics:latest
```

* Open `http://<host>:4444/` for the live [status page](#status-page). It stays up after the run until you press Ctrl+C (or `docker stop`), so you can read and download the results.
* `influxdb2-data` is InfluxDB's data volume (or a host path such as `/srv/influxdb2:/var/lib/influxdb2:ro`). Always mount it **read-only**.
* The default command is `migrate`. Other commands: `inspect`, `plan`, `export` (write `.lp.gz` files), `import` (send them), `compare` (check again), `serve` (status page of an export folder).
* When it finishes, `./export` holds `state.json`, `status.json`, `compare_report.csv` and `compare_report.html`. Nothing else, because the native flow writes no data files.

## Only a data directory (no running InfluxDB)

A copy of the InfluxDB 2 data directory (the folder containing `engine/`) is enough: no running InfluxDB, no token. Without the API, the bucket has to be given by ID. `inspect` finds it:

```bash
docker run --rm -v /path/to/influxdb2:/var/lib/influxdb2:ro \
  ghcr.io/isarrider/influx_2_victoriametrics:latest inspect
```

```
engine: /var/lib/influxdb2/engine

BUCKET_ID         NAME  SIZE     WAL  SERIES*FIELDS  FIRST                 LAST
7e05ccc630b4be7a  ?     32.2 MB  0 B  9              2024-01-01T00:00:00Z  2024-03-31T23:45:00Z

Suggested settings for the largest bucket:
  BUCKET_ID=7e05ccc630b4be7a
  START=2024-01-01T00:00:00Z   (also detected automatically when START is empty)
```

* Names (`NAME`) come from `influxd.bolt` in the same volume, or from the API with `INFLUX_URL` + `INFLUX_TOKEN`. If you mount only the `engine` folder, they are missing; the largest bucket is almost always yours.
* `FIRST`/`LAST` are read from the index of every `.tsm` file (no data blocks, so it's fast even for large buckets). Data still only in the WAL (written in the last minutes before InfluxDB stopped) is not included; the export itself does include it.
* Then run `migrate` with `BUCKET_ID=…` and without `INFLUX_URL`/`INFLUX_TOKEN`. START is detected from the TSM files the same way.
* If the directory has a different layout, point `ENGINE_PATH` directly at the `engine` folder.

A compose example is in [`docker-compose.example.yml`](docker-compose.example.yml).

## Backups, loose files, or any data folder: `SOURCE`

Mount whatever you have at `/source`. i2vm looks inside and finds out what it is:

```bash
docker run --rm -v /path/to/it:/source:ro ghcr.io/isarrider/influx_2_victoriametrics:latest inspect
```

| At `/source` | What i2vm does | You have to set |
|---|---|---|
| 2.x data folder (with `engine/`) | reads it in place | `BUCKET_ID` |
| 1.x data folder (with `data/`, `wal/`) | reads it in place | `DATABASE` |
| Backup made with `influx backup` (2.x) | unpacks the bucket, then reads it | `BUCKET_ID` or `BUCKET` (the name, no API needed); nothing if there is only one |
| Backup made with `influxd backup -portable` or `influxd backup` (1.x) | unpacks the database, then reads it | `DATABASE`, `RETENTION_POLICY`; nothing if there is only one |
| Single files of any name, in any subfolders | tells them by their content ([below](#files-with-any-name)); TSM files are linked, others converted | nothing |

```bash
docker run --rm -p 4444:4444 \
  -v /path/to/backup:/source:ro -v i2vm-export:/export \
  -e BUCKET=home_assistant \
  -e VM_URL=http://victoriametrics:8428 \
  ghcr.io/isarrider/influx_2_victoriametrics:latest
```

* **Everything else works as usual**: the check by InfluxDB's own exporter, one chunk per shard, stop and resume, the status page.
* **Backups need space.** TSM files are read at random positions, which does not work inside a `.tar.gz`, so the chosen bucket is unpacked first: into `<EXPORT_DIR>/unpacked`, or into `WORK_DIR` if the disk there is too small. i2vm checks the free space before it starts, keeps finished shards if you stop, and deletes the folder after a successful run. The backup itself is only read.
* **Several backups in one folder**: the newest one that has the bucket or database is used.
* **Refused instead of guessed**: a backup with missing files, a damaged archive, and an *incremental* 1.x backup (`….00` and `….01` for the same shard), because its files hold points twice. Make a full one with `influxd backup -portable`.
* **Loose files** all go into one migration, so put only files of one bucket or database there. If they are still in their shard folders, i2vm notices a mix and asks you to choose. `.tombstone` files (deleted data) next to the `.tsm` files are respected, `.wal` files are read too. Files whose times overlap become one chunk.
* An old and a compacted version of the same data (`000000001-000000001.tsm` next to `000000004-000000002.tsm`, copied at different times) hold the same points twice. Copy the files of a stopped InfluxDB in one go.
* **A `.tsm` file that was cut off** (its index is at the end) cannot be read: nothing in it has a name then. i2vm names it in the log, on the page and in `inspect`, and imports the others.
* `SOURCE` takes precedence over `ENGINE_PATH` and `DATA_PATH`, if `/source` exists. InfluxDB 3 is not supported.

### Files with any name

i2vm looks **into** the files, not at their names. So a folder with leftovers, renamed copies and exports is fine; `inspect` lists what was found, and what is used:

| Content | What i2vm does |
|---|---|
| TSM (`.tsm.bad`, `.tsm.tmp`, no extension, …) | checks the checksum of every block, uses the intact ones, and says how many are damaged |
| WAL segment | converts it to a TSM file |
| Line protocol, also gzipped: `influxd inspect export-lp`, `influx_inspect export`, own files | the same. Without a hint in the file, seconds, ms, µs or ns are told by the size of the timestamps |
| Annotated CSV of `influx query --raw` or the 2.x API | the same; it needs `_time`, `_field`, `_value` and `_measurement` |
| Anything else (notes, pictures, plain CSV) | ignored |

* **Nothing twice**: if another file has the data already, a file is left out, or only those of its blocks. This is done for TSM files; for converted ones only copies you put there yourself could overlap (an export *and* the TSM files it was made from).
* **Conversions are checked**: the new TSM file is read again and compared per series with the original. They need space in `WORK_DIR`, which i2vm checks first; the source is only read.
* From there on it is an import like any other, with the check by InfluxDB's own exporter.

### Files InfluxDB has set aside (`.tsm.bad`)

If InfluxDB cannot open a TSM file when it starts, e.g. after a power failure or with too little memory, it renames it to `*.tsm.bad` and carries on **without that data**. There is only one line about it in its log, so it is usually noticed much later, as a gap of one or more weeks. Often the file itself is intact.

i2vm finds such files in the shard folders of the bucket or database it reads, checks every block, and **imports them together with the rest**. Nothing has to be set: the missing week becomes a chunk like any other, at its place in time, checked by InfluxDB's own exporter. Only what is missing in the other files is used, so nothing is stored twice.

How you know it worked:

* **At the start** the list in the page (and the log) names each file, its time range, and how many of its blocks are intact.
* **At the end** the summary has one line per file, e.g. `360/000000004-000000002.tsm.bad (2021-05-03 … 2021-05-09): recovered completely: 12081 of 12081 blocks, 12069130 points in 2021-05-03_s360, all 26 series match`. If blocks are damaged or series differ, it says so instead.

If the bucket was imported before, without these files:

* **You still have its export folder**: start the same command again. Finished chunks are skipped, and only the missing weeks are imported.
* **You do not**: choose *import only these* next to the files in the page, or run with `ASIDE=only`, with the same db label, `RENAME` and `EXCLUDE` as before.
* If a file belongs *into* a chunk that is finished already (a shard with other files, or `CHUNK=month`), i2vm cannot add it there. It tells you, and `ASIDE=only` with another export folder is the way.

InfluxDB's folder is only read. Its exporter needs a folder with normal names, so i2vm makes one out of links in `WORK_DIR` and deletes it at the end. `ASIDE=off` leaves the files out.

## InfluxDB 1.x

Mount the 1.x data directory (the one containing `data/`, `wal/` and `meta/`, usually `/var/lib/influxdb`) read-only at `/var/lib/influxdb` and name the database. i2vm detects the version from what is mounted (`INFLUX_VERSION=auto`):

No `wal/` folder (only `data/` was copied, or the WAL was elsewhere)? That works, too. The WAL holds the points InfluxDB had not yet written to its TSM files when it stopped, so without it the newest ones may be missing: if you still have it, put it next to `data/` or set `WAL_PATH`.

```bash
docker run --rm -v influxdb-data:/var/lib/influxdb:ro \
  ghcr.io/isarrider/influx_2_victoriametrics:latest inspect
```

```
InfluxDB 1.x data: /var/lib/influxdb/data  WAL: /var/lib/influxdb/wal

DATABASE   RETENTION_POLICY  SIZE     WAL     SERIES*FIELDS  FIRST                 LAST
home       autogen           31.0 MB  1.2 MB  9              2024-01-01T00:00:00Z  2024-03-31T23:45:00Z
_internal  monitor           4.1 MB   0 B     212            2024-03-25T00:00:00Z  2024-03-31T23:50:00Z

Suggested settings for the largest database:
  DATABASE=home
  START=2024-01-01T00:00:00Z   (also detected automatically when START is empty)
  VM_DB=home   (optional: the db label InfluxDB 1.x clients usually set)
```

```bash
docker run --rm --network <your-docker-network> \
  -v influxdb-data:/var/lib/influxdb:ro \
  -v "$PWD/export:/export" \
  -e DATABASE=home \
  -e END=2026-11-01T00:00:00Z \
  -e VM_URL=http://victoriametrics:8428 \
  -e VM_DB=home \
  ghcr.io/isarrider/influx_2_victoriametrics:latest
```

* No API, no credentials: in 1.x the database and retention-policy names are the folder names, so everything works offline.
* `RETENTION_POLICY` is only needed when the database has more than one. Migrate them one after the other, each with its own export folder - points of the same series in two retention policies (e.g. raw data and a downsampled copy) would otherwise land in the same VictoriaMetrics series.
* `VM_DB`: Telegraf, Home Assistant and other 1.x clients writing to VictoriaMetrics usually send `?db=<database>`, so VM adds `db="<database>"`. Check your live series (see [Before you start](#before-you-start)) or run `plan`.
* The check uses `influx_inspect export` (in the image). Data directories with a different layout: set `DATA_PATH` and `WAL_PATH`.
* `_internal` is InfluxDB's own monitoring database; you normally don't migrate it.

## From VictoriaMetrics to VictoriaMetrics

Give i2vm the URL of the old VictoriaMetrics instead of InfluxDB data. Nothing has to be mounted, and the old one keeps running:

```bash
docker run --rm -it -p 4444:4444 \
  -v i2vm-export:/export \
  -e SOURCE_VM_URL=http://old:8428 \
  -e VM_URL=http://new:8428 \
  ghcr.io/isarrider/influx_2_victoriametrics:latest
# open http://<host>:4444/ and choose
```

What it is good for: moving to another machine or disk, splitting or joining databases, copying only a part, trying other storage settings with your own data (the size of both is compared), and **renaming series**, which VictoriaMetrics itself cannot do.

| What | How |
|---|---|
| Choose in the page | One entry per value of the `db` label, the rest by its `job`. Time range and *choose & rename* as with InfluxDB |
| Everything, without the page | `SOURCE_MATCH='{__name__!=""}'` |
| A part of it | `SOURCE_MATCH='{db="PV"}'`, `PV_power`, `{db="PV" or db="HA"}`, `{__name__=~"PV_.*",id!="test"}`; plus `START`, `END`, `EXCLUDE`, `RENAME` |
| Another db label | `VM_DB=new` replaces it. Empty: all labels stay as they are |
| Login | `SOURCE_VM_USER` / `SOURCE_VM_PASSWORD` |
| Rename inside one VictoriaMetrics | the same URL twice, `SOURCE_MATCH=old_name`, `RENAME='old_name => new_name'`; when it matches, delete the old series yourself |

In `RENAME`, labels are those the series really has, so a rule with labels names the db label, too: `PV_power{db="PV",id="b"} => W_value{db="PV",entity_id="garage"}`.

**How it copies.** The points travel as VictoriaMetrics' own compressed blocks (`/api/v1/export/native` → `/api/v1/import/native`), and i2vm does not unpack them; only the names are rewritten if there are rules. The target packs them anew when it stores them, so values with more than 12 significant digits can change after about the 12th, as [always with VictoriaMetrics](#what-the-check-proves). The check uses other APIs: it reads every point of both sides through `/api/v1/export` and compares them [as described below](#what-the-check-proves). One chunk is a week (`CHUNK` changes that).

**Repeating is safe.** Before a chunk is copied, both sides are compared if the target has anything of it: complete series are skipped, missing ones are copied. So a run that was stopped or has crashed continues by itself, even with a new export folder. Only a series that is there in part cannot be completed (VictoriaMetrics would store points twice): then i2vm stops before copying that chunk and names it. This happens if the connection broke in the middle of a series; delete the named series in the target and run again.

An export folder remembers its target. If you use it with another one, or the target was emptied, i2vm notices and compares everything again.

**Moving without a gap while data keeps coming in:**

1. Run i2vm. A source that is still being written is copied up to one minute ago, and i2vm says so.
2. Let the writers (Home Assistant, vmagent, …) send to the new VictoriaMetrics.
3. Run i2vm again with the same export folder and `END` = the moment of step 2. Only what came since step 1 is added.

| Check before | Why |
|---|---|
| `-retentionPeriod` of the target | Without it, VictoriaMetrics keeps **one month**. i2vm reads the setting and refuses to start if the data is older |
| `-dedup.minScrapeInterval` | Use the same value on both sides, otherwise they return different points for the same data. i2vm warns |
| Versions | VictoriaMetrics does not promise that its native format never changes. CI copies between v1.110 and the newest version in both directions; the check would find any other problem in the first chunk |
| Cluster | Use a URL that serves both reading and writing (vmauth). For the source, the read URL is enough: `http://vmselect:8481/select/0/prometheus` |
| Points on 1970-01-01 | are not found (VictoriaMetrics' index has no such day) |
| Series without a metric name | cannot be chosen by name and are not copied; i2vm says so if there are any |
| More than 30 000 series under one name | VictoriaMetrics does not list them (`-search.maxUniqueTimeseries`), so `inspect` and the page show fewer. They are copied and checked like all others |

`inspect` with `SOURCE_VM_URL` lists what there is, with the `SOURCE_MATCH` for each part. `compare` checks again. `plan` and `export` are for InfluxDB only.

## Plan first: how is this data already in VictoriaMetrics?

If VictoriaMetrics already holds live data from the same sources, run `plan` before migrating. It only reads, so it is safe against production:

```bash
docker run --rm -v influxdb2-data:/var/lib/influxdb2:ro -v "$PWD/export:/export" \
  -e BUCKET_ID=<id> -e START=2026-01-01T00:00:00Z -e END=2026-07-01T00:00:00Z \
  -e VM_URL=http://victoriametrics:8428 \
  ghcr.io/isarrider/influx_2_victoriametrics:latest plan
```

It decodes a sample (the newest `SAMPLE_HOURS` of data in the window, default 24), predicts the series the migration would create, looks them up in VictoriaMetrics (from `START`, or the last 90 days if that reaches further back, so both live data and earlier backfills are found) and prints:

```
STATUS         SERIES  EXAMPLE
MATCH_DB           28  °C_value{domain="sensor",entity_id="wohnzimmer_temp"}  [db="home_assistant"]
LABELS_DIFFER       2  W_value{entity_id="pv",friendly_name="PV"}  [friendly_name: InfluxDB "PV" vs VM "PV power"]
NOT_IN_VM           1  …

Suggested settings:
  VM_DB=home_assistant          (your live series carry db="home_assistant")
  END: no overlap - VictoriaMetrics has no data for these series inside 2026-01-01T00:00:00Z .. 2026-07-01T00:00:00Z
```

| Status | Meaning | What to do |
|---|---|---|
| `MATCH` | same name and labels as the live data | nothing |
| `MATCH_DB` | same, the live data has a `db` label | use the suggested `VM_DB` |
| `LABELS_DIFFER` | same name, other labels (e.g. a renamed `friendly_name`) | history and live data would become separate series in Grafana; decide whether that is fine |
| `NAMING` | found only under another name | use the suggested `SEPARATOR` / `SKIP_*` setting and the matching VM flag |
| `NOT_IN_VM` | not found | a series that no longer exists live, or a different naming scheme |

If VictoriaMetrics already holds data for these series **inside the migration window**, `plan` suggests `END` = the first such point, so the backfill does not duplicate it. Every series goes to `plan.csv` in the export folder.

## Before you start

| Check | Why | Risk if skipped |
|---|---|---|
| VictoriaMetrics `-retentionPeriod` covers your oldest data (e.g. `100y`) | VM silently drops samples older than the retention period, and without the flag that is **one month** | 🟢 i2vm reads the setting and refuses to start (not possible behind vmauth: then the first check reports `MISSING_IN_VM`) |
| `END` = the moment your writers switched to VictoriaMetrics | Otherwise the backfill overlaps data VM already has, so you get duplicates | 🟡 Compare reports `DIFF_COUNT` / `EXTRA_IN_VM` |
| `VM_DB` gives the same `db` label as your live data | VM adds `db=<VM_DB>` from `/write?db=…`; a different value means separate series | 🟡 History and live data show up as two series in Grafana |
| Your VM InfluxDB flags are mirrored (see [Configuration](#configuration)) | Compare has to predict VM's metric names | 🟢 Only affects the compare |
| **Stop InfluxDB** (recommended) | i2vm only reads the files, InfluxDB itself is not needed. Stopped, nothing compacts or changes between import and check, and the board has more RAM and IO for the migration. i2vm warns if the WAL changed in the last 5 minutes | 🟡 Running works too (files are re-listed per chunk), but is slower and can show harmless differences while InfluxDB writes |

To check which `db` label your live series have:

```bash
curl -s 'http://<vm>:8428/api/v1/series?match[]={__name__=~".+"}&limit=5'
```

## Configuration

Every option is an environment variable (or a CLI flag, see `i2vm migrate --help`).

| Variable | Default | Meaning |
|---|---|---|
| **Source** | | |
| `DECODER` | `native` | `native`: i2vm's decoder streams to VM (no temp files). `influxd`: the 1.0 flow with `.lp.gz` files |
| `READ_AHEAD` | `8` | MiB the decoder asks the kernel to read ahead: exactly the TSM blocks it needs next, read in the background while it decodes. Mainly for SD cards and HDDs. `0` = off |
| `SOURCE` | `/source` | Any InfluxDB data: data folder, backup or single files of any name ([details](#backups-loose-files-or-any-data-folder-source)). Used if the folder exists |
| `ASIDE` | `with` | Files InfluxDB has set aside ([`.tsm.bad`](#files-influxdb-has-set-aside-tsmbad)): `with` the rest, `only` these, or `off` |
| `WORK_DIR` | `<EXPORT_DIR>/unpacked` | Where backups are unpacked and other files converted; deleted after a successful run |
| `INFLUX_VERSION` | `auto` | `auto`: 2.x if `ENGINE_PATH/data` exists, else 1.x if `DATA_PATH` exists. Or `1` / `2` |
| *VictoriaMetrics* | | |
| `SOURCE_VM_URL` | – | Copy from this VictoriaMetrics instead of InfluxDB ([details](#from-victoriametrics-to-victoriametrics)) |
| `SOURCE_MATCH` | choose in the page | What to copy from it, as a selector. Without a page: everything |
| `SOURCE_VM_USER` / `SOURCE_VM_PASSWORD` | – | Basic auth for it |
| *2.x* | | |
| `ENGINE_PATH` | `/var/lib/influxdb2/engine` | InfluxDB 2 engine directory |
| `BUCKET_ID` | – | Bucket ID. Either this… |
| `BUCKET` | – | …or the bucket name, resolved via the API (needs `INFLUX_URL` + `INFLUX_TOKEN`) |
| `INFLUX_URL` / `INFLUX_TOKEN` / `INFLUX_ORG` | – | Only needed for `BUCKET` (name lookup), bucket names in `inspect`, and the START fallback |
| *1.x* | | |
| `DATA_PATH` | `/var/lib/influxdb/data` | InfluxDB 1.x data directory (one folder per database) |
| `WAL_PATH` | `/var/lib/influxdb/wal` | InfluxDB 1.x WAL directory |
| `DATABASE` | – | Database to migrate (required for 1.x) |
| `RETENTION_POLICY` | the only one | Required when the database has several |
| **Time window** | | |
| `START` | oldest point | RFC3339. Empty = oldest point from the TSM files (offline); if those have no data yet, ask the InfluxDB API |
| `END` | last point | RFC3339, exclusive. Without it everything InfluxDB has is migrated, WAL included. Only needed if something already writes the same data to VictoriaMetrics: then set it to the moment that started (your cut-over time) |
| `CHUNK` | `shard` | Unit of import, check and resume. `shard`: one chunk per InfluxDB shard (folder of TSM files; 7 days for buckets / retention policies with infinite retention), so every file is read by exactly one chunk and import and check read it together (see [Speed](#speed)). Or `year`, `month`, `week`, `day` (calendar). Keep the same value for an export folder: i2vm refuses a folder filled with another `CHUNK` |
| `FORCE` | `false` | Redo chunks that `state.json` marks as done (re-importing creates duplicates, see below) |
| `EXCLUDE` | – | Do not import these: names as in VictoriaMetrics, `*` = anything, separated by commas, e.g. `*_str, sun_*`. See [Choosing and renaming](#choosing-and-renaming-series) |
| `RENAME` | – | Import under other names: `old => new`, separated by `;` or lines, e.g. `PV_power => W_value{entity_id="meter_$id"}` |
| `SPEED` | `100` | Percent of the time i2vm works (1-100), to keep the machine usable. Can be changed in the page |
| `ALLOW_EXISTING` | `false` | Import even if VictoriaMetrics already holds points of the same series in the time range. Without it, i2vm refuses, see [Importing twice](#importing-twice) |
| **Destination** | | |
| `VM_URL` | `http://victoriametrics:8428` | VictoriaMetrics single-node URL (or vmauth in front of a cluster) |
| `VM_DB` | – | Sent as `/write?db=…` and becomes the `db` label. Empty = no label |
| `VM_USER` / `VM_PASSWORD` | – | Basic auth |
| `BATCH_BYTES` | `8388608` | Uncompressed bytes per `/write` request |
| `PIPELINE` | `true` | Send while decoding: a sender thread uploads the previous batch while the next one is decoded (still one request at a time, same order). `false`: wait for each request |
| `UPLOAD_COMPRESSION` | `zstd` | `zstd`: less CPU and fewer bytes than gzip; if VictoriaMetrics rejects it (older release), i2vm notes it and uses gzip for the rest of the run. `gzip`: works with every VM. `none`: least CPU, most bytes (fine on a fast LAN) |
| **Check / compare** | | |
| `CHECK` | `influxd` | Reference for the check: `influxd` (independent: InfluxDB's own exporter, `influxd inspect export-lp` for 2.x or `influx_inspect export` for 1.x, both in the image), `native` (our decoder again: catches import losses only), `off` |
| `PARALLEL_CHECK` | `true` | `migrate`: read the check's reference while the chunk is imported (one more CPU core, the disk reads each block once). `false`: one after the other, e.g. on a single-core board |
| `DB_LABEL` | `db` | VM `-influxDBLabel` |
| `SEPARATOR` | `_` | VM `-influxMeasurementFieldSeparator` |
| `SKIP_MEASUREMENT` | `false` | VM runs with `-influxSkipMeasurement` |
| `SKIP_SINGLE_FIELD` | `false` | VM runs with `-influxSkipSingleField` |
| `STRING_FIELDS` | `zero` | `zero`: expect string fields as series with value 0 (VM default). `skip`: you drop them via relabeling |
| `MATCH` | own metrics | Series selector for the VM side of the check. By default VictoriaMetrics is asked for exactly the metric names a chunk contains, with the db label from `VM_DB` (or without one), so live data and other buckets in the same VictoriaMetrics are not reported as differences |
| `REL_TOL` | `1.1e-12` | Relative tolerance per value; VictoriaMetrics keeps 12 significant digits. Raise it only if VictoriaMetrics runs with `-precisionBits` below 64 |
| `NO_COMPARE` | `false` | Same as `CHECK=off` for `migrate` |
| `EXPORT_DIR` | `/export` | The export folder: `state.json`, `status.json`, `progress.html`, the reports, `plan.csv`, `i2vm.log` (and `.lp.gz` files only with `DECODER=influxd` / `export`) |
| `SAMPLE_HOURS` | `24` | `plan`: hours of the newest data in the window to sample |
| `LOG_FILE` | `<EXPORT_DIR>/i2vm.log` | Copy of the log, appended per run; `off` disables it |
| **Status page** | | |
| `STATUS_PORT` | `4444` | Port of the read-only [status page](#status-page) (`migrate`, `serve`); `0` = off |
| `STATUS_BIND` | `0.0.0.0` | Address it listens on; `127.0.0.1` = this machine only |
| `STATUS_KEEP` | `true` | `migrate`: keep serving the page after the run, until Ctrl+C / `docker stop`. `false`: exit right after the run (scripts, cron) |

## Progress, times and summary

While `migrate` runs, a progress line appears every 15 seconds, and every chunk ends with its exact times:

```
[i2vm]   2026-03 import  42% · 5.83 M lines · 412 k/s · chunk ETA 1m35s · total ETA 1h12m
[i2vm]   2026-03 check   71% · 9.87 M lines · 380 k/s · chunk ETA 14.2s · total ETA 1h03m
[i2vm] 2026-03: done in 1m48s (import 52.3s, check 55.7s via influxd) · 2026-12-21 20:31:02 → 2026-12-21 20:32:50 · total ETA 1h02m
[i2vm] 2026-03: size so far: InfluxDB ~480.0 MB → VictoriaMetrics 95.0 MB · 5.1x smaller
```

| Value | How it is computed |
|---|---|
| import % | TSM block bytes read so far / estimated TSM bytes of the chunk |
| check % | lines checked / lines imported for the chunk |
| chunk ETA | time so far, extrapolated by the share done; during the import it includes the expected check (ratio check/import of the chunks so far, 1:1 at the start) |
| total ETA | throughput of the run so far (estimated TSM bytes per second, import + check) applied to the chunks still to do |

The estimated TSM bytes of a chunk are each file's size times the share of its time range that overlaps the chunk: good for an ETA, not exact.

### Status page

`migrate` serves a **status page** on port 4444 (`STATUS_PORT`). Publish the port and open it in a browser:

```bash
docker run --rm -it -p 4444:4444 ... ghcr.io/isarrider/influx_2_victoriametrics:latest
# open http://<host>:4444/
```

It also fits a phone: the speed slider gets its own row, and wide tables scroll sideways in their own box.

It updates itself every second (adjustable on the page; i2vm samples once a second) and shows:

| Section | Content |
|---|---|
| Header | source → target, phase (running / finished / differences / stopped / failed), host, version, start, elapsed |
| Overview | overall progress (by estimated TSM bytes) with ETA and finish time, then the cards in three groups (progress, data flow, target): chunks done / skipped / total; points imported; import and check rate now; TSM data read; **how much came from disk vs. the page cache**; upload size and compression ratio; **what VictoriaMetrics holds in total** (size, points, free disk space; now and at the start) and how much it grew; **free space on the target** with a bar for what the run still needs (orange above 60 %, red above 90 % of the free space; estimated from the size of the chunks imported so far); **how much smaller than InfluxDB** (updated after every chunk); time spent on import and check |
| Current chunk | step (importing with the check in parallel, waiting for the check, comparing), import and check progress bars, lines read / sent / checked, bytes read vs. estimate, rates, resume point after a stop |
| Over time | charts with hover values and a data table each: lines/s (import, check), reads/s (all reads vs. from disk: the page-cache effect), CPU of i2vm and the exporter, their memory, system memory and page cache, upload bytes/s |
| Chunks | a strip with one cell per chunk, and a table: state (OK / DIFF / running / imported, unchecked / partial / pending), estimated TSM size, lines, resume point, import and check time, rate, series OK, points expected vs. in VM, what it was checked against, start and end |
| Check results | totals per status, and the series that did not match (first 500, filterable; the CSV report has all). *show … points* lists **exactly the points that differ**, with the value in InfluxDB and in VictoriaMetrics |
| Gaps | when nothing at all was written, and unusual pauses of single series ([details](#gaps-in-the-data)) |
| Summary | the end-of-run summary (see below) |
| Resources | i2vm and the exporter it started (CPU, RSS, threads, bytes read from disk / in total), load, memory, page cache, swap |
| Configuration | every setting of the run - never passwords or tokens |
| Log | the most recent lines (filter, follow, progress lines on/off), the last 5000 on request, and links to the reports, `state.json`, `status.json` and `i2vm.log` |
| ⬇ download all | every file above in one `i2vm-export.tar.gz` (opens with `tar xzf`, 7-Zip, or Windows Explorer) |

Details:

* **What it can do**: show, download, start entries of the list when no bucket was set ([details](#choosing-in-the-page)), and **stop the current run** (■ stop, asks once more). Stopping works like Ctrl+C: the current batch is still sent and the exact position is noted, but i2vm and the page keep running. The **speed slider** slows the run down while it is going, or pauses it ([details](#speed-slider)). Only the files listed above are downloadable. Bind it to one interface with `STATUS_BIND` (e.g. `127.0.0.1` behind a reverse proxy; relative URLs, so a sub-path works), or switch it off with `STATUS_PORT=0`. There is no login: series names and paths are visible to whoever reaches the port.
* **The page stays after the run** (`STATUS_KEEP=true`, the default) until Ctrl+C / `docker stop`; the exit code is still that of the run (0 all OK, 1 differences or error, 130 stopped during the run). For scripts and cron jobs set `STATUS_KEEP=false`.
* **Do I need the export volume?** Only to be able to resume, or to keep the files:

  | You start with | Files are kept | Resume after a stop | Reports and log |
  |---|---|---|---|
  | `-v <name>:/export` | in the volume | 🟢 yes, same command again | stay in the volume, `serve` works later |
  | no volume | in RAM (`/dev/shm`), nothing on the SD card except a tiny marker file | 🟡 from the list in the page, as long as this container runs; 🔴 not in a new one: start over with an empty VictoriaMetrics | ⬇ download from the page before stopping |
  | no volume, `STATUS_KEEP=false` or `STATUS_PORT=0` | in the container (there is no page to download from) | 🔴 no | `docker cp`, if you did not use `--rm` |

  i2vm detects this by itself and says so at the start (log and page). If the RAM disk gets tight (Docker gives a container 64 MB), the files move to the container's folder between two chunks. A container *without* a volume that already imported something and is started again (`docker start`, a restart policy) refuses to run: its state is gone, and importing again would store every point twice. `export` and `DECODER=influxd` write the full data as files and never use RAM. For long runs, use the volume: a power cut then costs one chunk, not everything.
* **`i2vm serve`** shows the page for an export folder - a run in another container, or a finished one. It reads `status.json`, which `migrate` writes every 10 s and at the end, and changes nothing in the folder:

  ```bash
  docker run --rm -p 4444:4444 -v i2vm-vbus-all:/export:ro \
    ghcr.io/isarrider/influx_2_victoriametrics:latest serve
  ```

  For export folders from before 1.5 (no `status.json`) it shows the chunk table from `state.json`.
* Raw data: `http://<host>:4444/api/status` (JSON, everything the page shows), `/api/log?n=500`, `/files/<name>`, `/download/i2vm-export.tar.gz`, `/healthz`.
* Process and memory values come from Linux `/proc`; CPU and "from disk" cover i2vm and the `influxd` / `influx_inspect` it started, not other processes.
* If the port is taken, the migration runs anyway and logs a note.

`progress.html` (a static page in the export folder, reloading every 15 s) is still written, for setups that only have the folder. Without a browser, `tail -f /path/to/export/i2vm.log` shows the same progress lines.

### Choosing in the page

Without `BUCKET_ID`, `BUCKET` or `DATABASE`, `migrate` does not know what to do, so it opens the page with a list and waits:

* **Names without a token**: bucket names are read from `influxd.bolt`, InfluxDB's metadata file, which is in the same volume. If it is missing, the measurements usually tell which bucket is which.
* **Several at once**: the ticked ones run one after the other, and you can add more while one is running. Each gets a tab. If one fails or has differences, the others still run. ■ stop ends the current one and removes the waiting ones; Start continues it later.
* **Already there?** Start first checks whether VictoriaMetrics has this data already, and asks before importing it twice ([details](#importing-twice)).
* **db label, from, to** are set per bucket. `VM_DB`, `START` and `END` from the command line are the defaults. The page shows which db labels VictoriaMetrics already has.
* **Resume**: each bucket has its own folder in the export folder (`/export/<bucket id>`). Start the container again, and the list shows how far each one got, with the settings you used; Start continues exactly there. If you set `BUCKET_ID` later instead, i2vm finds that folder too.
* **Who may start?** There is no login. Whoever can open the page can start what is in the list, but nothing else: the target (`VM_URL`) and all paths come only from the `docker run` command, so the data cannot be sent anywhere else. `STATUS_BIND=127.0.0.1` limits the page to the machine itself.
* It needs a page that stays open: with `STATUS_KEEP=false` or `STATUS_PORT=0`, a missing bucket is an error as before. Loose `.tsm` files and backups with a single bucket start right away, because there is nothing to choose. If other files are found by their content, the page shows them first.

### Choosing and renaming series

*choose & rename…* next to a bucket lists everything in it by measurement and field, with size and number of series:

* **Ticks** decide what is imported. Excluded data is not even read. Text values can be unticked with one click (VictoriaMetrics has no text, it stores them as 0).
* **New name**: empty means the name VictoriaMetrics gives by itself (`measurement_field`). Below the field you see the exact result, and what VictoriaMetrics already has under that name; a click on such an example takes over its name and labels.
* **✓ continues the series already there** appears when name and all labels are the same as those of an existing series, including the db label. Old and new data then form one line.

| New name | Result |
|---|---|
| `W_value` | this name, the labels stay |
| `W_value{entity_id="meter_b"}` | this name and exactly these labels |
| `W_value{entity_id="meter_$id"}` | `$id` = old value of the label `id`, so one rule fits many series |

*▸ n series* opens the single series, which can have rules of their own; they go before the rule for the name. If several series become one, the page and the log say so: fine if they follow each other in time (a replaced device), otherwise their points are mixed.

Without the page: `EXCLUDE` and `RENAME`, with old names as VictoriaMetrics would call them, without the db label:

```bash
-e EXCLUDE='*_str, PV_debug' \
-e RENAME='PV_power => W_value{entity_id="meter_$id"}; PV_power{id="b"} => W_value{entity_id="garage"}'
```

The settings are stored in `state.json`, and a run is always continued with those it was started with. The check knows them, too: the import rewrites the lines, while the check works out the expected series from the original line of InfluxDB's exporter, so a mistake would show up. They need `DECODER=native` (the default).

### Speed slider

While something is running, the top of the page has a slider and a pause button. The speed is a share of the time: at 50 % i2vm works half of the time and rests the other half, in very short turns. That slows down reading, decoding and uploading, and also the check with `influxd` / `influx_inspect`, which have to wait until i2vm reads on. A change takes effect at once, and the time left follows. Paused, everything stays open and continues with the next line; unlike after a stop, nothing has to be started again. `SPEED=30` sets the speed to start with.

*freeze page* is something else: it only stops the refresh of the page.

### Gaps in the data

The check reads every point of InfluxDB anyway, so it also notes the pauses between them:

* **No data at all**: times when nothing of the whole bucket was written (power, network, InfluxDB down), to the minute.
* **Single series**: pauses that are unusual *for this series*. Nothing needs to be configured, each series is compared with itself. A pause is listed if it is at least 5 minutes long, more than 10 times the usual interval of the series, and rare, i.e. pauses of that length happen less than once in 10 days (at most 3 times in shorter periods). So a meter that reports every 10 s stands out after 5 minutes, a thermometer that reports on change only after an unusually long silence, and the nights of a solar inverter not at all, but a day without it does.
* Series that pause at the same time (all values of one device) are one entry. Pauses explained by a time without any data are left out.

The page shows them with a time bar; clicking a series opens that time in VictoriaMetrics' own page (vmui), if your browser reaches `VM_URL`. `gaps.csv` has all of them (`kind, from, to, duration, seconds, series, examples, typical_interval_s`), and the summary has the totals. The list grows chunk by chunk and is continued after a stop (`gaps.json`). What counts as usual is only clear after some weeks of data, so entries can disappear again during a run.

It is information only: a gap in InfluxDB is a gap in VictoriaMetrics, too, and no reason for the check to fail. With `CHECK=off` there is no list, and chunks checked by a version before 2.4 are missing in it. `compare` creates it for all chunks without importing anything.

### Importing twice

VictoriaMetrics stores a point that is sent twice twice. `state.json` prevents that for a repeated run, but a run with a new volume, or without one, knows nothing about the earlier one. So before importing anything, i2vm asks VictoriaMetrics:

1. It predicts the bucket's series from the TSM index, with the same names and labels the check uses.
2. It looks up which of them VictoriaMetrics has (`/api/v1/series`, an index lookup).
3. For those, it looks for a point inside the time range that is to be imported (at most 300 series, spread over all).

If there is one, nothing is imported: the page asks (*import anyway* is possible), and a run with `BUCKET_ID` / `DATABASE` ends with exit code 1. `ALLOW_EXISTING=true` skips the question.

No reason to refuse: live data that starts exactly at `END` or later, other series that share a metric name, the same series with another db label, and chunks the export folder already knows. If VictoriaMetrics does not answer `/api/v1/series` (e.g. a proxy blocks it), a note is logged and the import starts; duplicates then show up in the check of the first chunk.

### Log file

Everything logged also goes to **`i2vm.log` in the export folder**, appended with a timestamp per line and a separator line per run, so the history survives `docker run --rm`. `LOG_FILE=/path/x.log` puts it elsewhere, `LOG_FILE=off` disables it.

Times carry their UTC offset (`2026-12-22 01:42:00+01:00`), and the **status page shows them in your browser's time zone**, so no time settings are needed. In the log file and `docker logs` they are UTC; for local time there, add `-v /etc/localtime:/etc/localtime:ro`. The migrated data is always UTC, and so are the data windows (START, END, chunk boundaries). Every chunk's start, end, import and check time is also stored in `state.json` and shown in the HTML report.

At the end, a **summary** goes to the log and to the top of the HTML report:

| Line | Meaning |
|---|---|
| Points imported | lines sent to VM in this run |
| InfluxDB TSM size (window) | estimated on-disk size of the migrated window in InfluxDB, and bytes per point |
| TSM blocks read | what the decoder actually read |
| Line protocol sent | raw size → size on the wire, with the compression ratio |
| VictoriaMetrics before / now | everything VictoriaMetrics holds, not only this migration: size, number of points (`vm_rows`; deleted points and duplicates count until a merge removes them) and free disk space. Also logged at the start. VictoriaMetrics usually needs a fraction of InfluxDB's size, so the warning that the rest may not fit comes after the first chunks, when the ratio is measured |
| VictoriaMetrics growth | `vm_data_size_bytes` from VM's `/metrics` after minus before the run, and bytes per point. It is measured **before** VM's background merges (merged data is usually smaller), and it includes anything else written to VM meanwhile, so it is exact only on a VM that receives nothing else. `n/a` if `/metrics` is not reachable (e.g. behind vmauth) |
| Size compared | the two sizes above side by side. Also logged and shown in the page after **every chunk**, as a running total of the run: VM merges in the background, so the growth during one single chunk says little. The InfluxDB side is the size of the imported blocks in the TSM files (estimate; a chunk that was resumed counts only for the lines this run sent) |
| Files compared | how many files both databases keep for this data. InfluxDB: everything in the folders of the migrated shards (data, index, WAL) and the series file. VictoriaMetrics: its parts on disk (`vm_parts`) after minus before the run, times five, because each part is a folder with five files. Background merges reduce them further. A small database can have more files afterwards, then it says so. Only after a complete run that was not resumed |
| Set-aside file | what became of each [`.tsm.bad`](#files-influxdb-has-set-aside-tsmbad) file: recovered completely or in part, with points and check |
| Files in the folder | at the end i2vm goes through **every file** in the mounted folder and accounts for it: read, InfluxDB's index and settings, other buckets or databases, copies of what was imported, no InfluxDB data. A file that has data and was **not used**, e.g. an old export next to the database or a shard copied to the wrong place, is named here, on the page and, with its time range, in the log. (Not for backups, which have their own list of files) |
| Time / Throughput | total, import and check times; lines per second |

## Reading the compare report

`compare_report.html` gives the overview: verdict, number of series per status, one row per chunk, and the differing series (up to 1000 rows). Open it in any browser; it is a plain file, no server involved.

`compare_report.csv` has everything, one row per chunk and series: `chunk, status, series, export_count, vm_count, count_delta, export_sum, vm_sum, export_first, vm_first, export_last, vm_last, differs_in`. `differs_in` is the first hour (UTC) that differs, and how many more there are.

`compare_points.csv` is written when something differs: the exact points, with time and the value on each side (`chunk, series, time, influxdb, victoriametrics`; empty = not there, several values at one timestamp separated by `;`). For that, the first differing hour is read again from both sides, for at most 20 series and 3 different hours per chunk, and 3 chunks per run.

| Status | Meaning | Usual cause | Fix |
|---|---|---|---|
| 🟢 `OK` | Count, sum, first and last timestamp and every hour's fingerprints match | – | – |
| 🔴 `MISSING_IN_VM` | Series exists in the export, not in VM | Retention too short, chunk not imported, series dropped by relabeling | Check `-retentionPeriod`, run `import` again (state shows which chunks are done) |
| 🟡 `EXTRA_IN_VM` | Series in VM but not in the export | Live data in the window (`END` too late), naming flags differ, string fields with `STRING_FIELDS=skip` | Fix `END` / naming flags |
| 🟡 `DIFF_COUNT` (VM has more) | Duplicates | A chunk was imported twice (`FORCE`), or the window overlaps live data | Run VM with `-dedup.minScrapeInterval=1ms`, which drops samples with identical timestamps |
| 🟡 `DIFF_COUNT` (VM has fewer) | Points merged | Several points within the same millisecond (VM stores ms, InfluxDB ns) together with dedup | Usually harmless |
| 🔴 `DIFF_SUM` with equal count | Values changed | Should not happen, so look at the series in vmui | – |
| 🔴 `DIFF_TIME` | Same number of points, but at least one timestamp differs; `differs_in` says in which hour | Should not happen | Compare that hour in InfluxDB and vmui |
| 🔴 `DIFF_VALUE` | Timestamps match, but at least one value differs, or values are swapped | Should not happen. `-precisionBits` below 64 rounds values | Compare that hour in InfluxDB and vmui; with `-precisionBits` raise `REL_TOL` |
| 🟡 `DIFF_RANGE` | First/last timestamp differ | Follows from one of the above | – |

### What the check proves

Both sides are read completely, point by point: InfluxDB through its own exporter (`CHECK=influxd`, code that i2vm shares nothing with), VictoriaMetrics through `/api/v1/export`. Keeping all points to compare them one by one would need too much memory on a small board, so each side reduces them, per series, to:

| Compared | Strictness | Finds |
|---|---|---|
| Number of points | 🟢 exact | lost or duplicated points |
| First and last timestamp | 🟢 exact (ms) | a wrong window |
| Every hour: sum of a 64-bit hash of each timestamp | 🟢 exact (ms) | a single shifted point, one lost and another one doubled |
| Every hour: sum of value × a weight that depends on the timestamp | 🟢 1.1e-12 per value | a single wrong value, swapped values, errors that cancel each other out |
| Sum of all values | 🟡 same tolerance, over the whole chunk | shown in the report for orientation |

**Why a tolerance at all:** VictoriaMetrics stores decimals, not doubles. Measured (v1.110, 12 kinds of data with 40 000 points each, before and after a forced merge): values with **up to 12 significant digits come back exactly**, longer ones within 1e-12 of the value. A value can lose more only if a far larger one (about a factor of 1000 or more) sits next to it in the same series: up to 1.4e-15 of the larger one.

**What remains:** the tolerances of an hour's points add up. A single wrong value is found if it is off by more than about 3e-12 × the number of points in that hour, relative to the typical value: 1 part in 10⁹ with a point every 10 s, 1 in 10⁸ with one per second. Two different sets of timestamps with the same fingerprint are possible in theory (1 in 2⁶⁴). Chunks longer than about 8 days use longer groups (at most about 200 per series), which makes the value check coarser in proportion; `CHUNK=shard` with weekly shards uses hours. Extra data under a metric name that does not occur in the chunk is not looked for.

`CHECK=native` compares against i2vm's own decoder: the same strictness, but a decoder bug would be on both sides.

## What VictoriaMetrics does with InfluxDB data

This was verified end-to-end against real InfluxDB 2.7 / 2.x and VictoriaMetrics in CI ([`tests/integration.sh`](tests/integration.sh)):

| Influx line protocol | Stored in VictoriaMetrics |
|---|---|
| `°C,entity_id=x value=21.5` | `°C_value{db="…",entity_id="x"} 21.5`, i.e. `<measurement>_<field>`, tags become labels |
| Escaped spaces/commas (`entity_id=pv\ power,zone=a\,b`), spaces in measurement names | Unescaped label values / names, kept 1:1 |
| `on=true` / `on=false` | `state_on` with 1 / 0 |
| `starts=5i` | `state_starts` with 5 |
| **String fields** (`friendly_name_str="Wohnzimmer"`) | ⚠️ **A series with value 0 for every point**, e.g. `°C_friendly_name_str` |
| Nanosecond timestamps | Truncated to milliseconds |
| Series with different tag sets | Each keeps exactly its own tags |

### Home Assistant: string attributes

Home Assistant's InfluxDB integration writes every attribute as a `*_str` field. In VictoriaMetrics these turn into series of zeros, for the backfill **and** for your live data. To get rid of them, drop them with VM relabeling (`-relabelConfig=/etc/vm/relabel.yml`):

```yaml
- action: drop
  if: '{__name__=~".+_str"}'
```

Then run the compare with `STRING_FIELDS=skip`. Alternatively, limit what HA writes with the integration's `ignore_attributes` option.

### Grafana

VictoriaMetrics doesn't speak InfluxQL or Flux. Dashboards need a Prometheus-type datasource pointing at VM and MetricsQL queries, e.g. `mean("value") … GROUP BY time($__interval)` becomes `avg_over_time(°C_value{entity_id="wohnzimmer_temp"}[$__interval])`. Metric names with special characters such as `°C_value` must be written as `{__name__="°C_value", …}`.

Graphs can look different from InfluxDB even with identical data (see the VictoriaMetrics [migration guide](https://docs.victoriametrics.com/guides/migrate-from-influx/)):

| Difference | InfluxDB | VictoriaMetrics | What to do |
|---|---|---|---|
| Gaps in the data | Shown as gaps (unless `fill(previous)`) | Filled by default (series are treated as continuous) | Start VM with `-search.setLookbackToStep` to fill at most one step |
| `GROUP BY time(…)` | In the query | The `step` / `$__interval` of the range query | `avg_over_time(m[$__interval])` |
| Extra points | – | Appear if the step is smaller than the data resolution | Set the panel's *Min interval* to the sensor's write interval |
| Real last value | `last()` | `last_over_time(m[…])` / `tlast_over_time` | Use it for stat panels (e.g. meter readings) |

## Re-running and resuming

### Stopping and resuming

Ctrl+C (in `docker run -it` or a terminal) and `docker stop` end a run **cleanly**:

| Interrupted during | What happens | Next run |
|---|---|---|
| import | the lines already batched are sent, the number of lines of the chunk VictoriaMetrics confirmed goes to `state.json` (`partial_lines`), exit code 130 | skips exactly these lines and continues with the next one: nothing missing, nothing twice |
| check | ends within a few thousand lines; the chunk stays imported but unchecked | only checks the chunk |
| `export` | the half-written chunk file is deleted, a running `influxd` / `influx_inspect` is ended | exports the chunk again |

* A second Ctrl+C ends it immediately (then the current chunk is imported again from its last confirmed line, or from the start if `state.json` was not written yet).
* `docker stop` waits 10 s by default before it kills; sending the last batch normally takes well under a second. On a slow link use `docker stop -t 60`.
* The exact resume relies on the files being unchanged between the runs - another reason to [stop InfluxDB](#before-you-start) for the migration. The check of the chunk would show any difference.
* The rare case that the very last batch fails while stopping: VM may or may not have stored it, so at most that one batch can end up twice. The check shows it; `-dedup.minScrapeInterval=1ms` in VM removes it.

* Running the same command again is safe at any time:

  | Chunk state in `state.json` | What a new run does |
  |---|---|
  | imported and checked OK | skipped |
  | imported, check missing or failed | only checked again, **not** imported again |
  | not imported | imported, then checked |

  So after a failed check you can fix the cause (e.g. `VM_DB`, a naming flag) and simply run again, without creating duplicates.
* `compare` on its own can be repeated as often as you like. It uses a chunk's `.lp.gz` file if there is one (1.0 flow), otherwise it streams the reference from `CHECK` again.
* `FORCE=true` imports again. Without `-dedup.minScrapeInterval` in VM this doubles the points of those chunks, and the check will show it.
* To redo a single chunk, delete its entry from `state.json` and run again.
* After importing, and again before every compare, the tool POSTs to `/internal/force_flush` and `/internal/resetRollupResultCache`, so the backfilled data is visible immediately and Grafana doesn't show cached gaps. (POST, because recent VictoriaMetrics releases reject GET on these endpoints with HTTP 405; older releases accept both.)
* That flush is not always enough: VictoriaMetrics does not wait for points it is just storing by itself, and it remembers for up to 10 s which series a question matched. So i2vm words each question differently (a condition `i2vm_look!="…"` that is always true), and if points seem to be missing right after an import, it looks again for up to 12 s before it reports them.
* If an export folder says that a chunk was imported, but VictoriaMetrics has nothing of it (another one, or emptied), i2vm refuses to go on with this folder instead of skipping what it thinks is done. Use a new folder.

## Speed

The import sends **one request at a time on purpose**, one chunk after the other. That keeps the extra load on a VictoriaMetrics that is already serving live data low and predictable, the chunks are imported strictly in time order, and resuming after an interruption stays exact.

Within that, three things overlap (1.7):

| Overlap | How | Switch |
|---|---|---|
| **Send while decoding** | a sender thread compresses and uploads batch N while the decoder fills batch N+1. Per batch the time is the slower of the two instead of their sum: up to 2× when decoding and sending take about as long (e.g. a Pi with 100 Mbit). At most two batches exist (2 × `BATCH_BYTES` RAM), one request is in flight, and `state.json` only counts lines VM confirmed, so a stop still resumes exactly | `PIPELINE` |
| **Read-ahead** | the decoder knows from the TSM index which byte ranges the chunk needs, and tells the kernel (`posix_fadvise`) to read the next `READ_AHEAD` MiB of them in the background. The disk works while the CPU decodes, and nearby blocks (gaps up to 64 KiB) become one larger read. Helps on SD cards and HDDs, does nothing measurable on SSDs or data already in RAM | `READ_AHEAD` |
| **Parallel check** | the check's reference is read while the chunk is imported; the page cache serves the blocks to the second reader | `PARALLEL_CHECK` |
| **Fast check** | InfluxDB's exporters write all points of one series and field one after another. Lines that start exactly like the previous one only have their value and timestamp read; the series name, labels and key are reused. Every other line (a new series, several fields, anything unusual) gets the full parse, so the result is identical - a unit test compares both on 200 000 random lines. Measured: the check of 7.8 M points 14.0 s → 1.5 s; on a Pi 4 the check was the limit at ~90 k lines/s (i2vm at 100 % of one core) | always on |
| **One chunk per shard file** | InfluxDB stores its data in shards (a folder of TSM files per week, for infinite retention). With `CHUNK=shard` a chunk is exactly one shard: the import and the parallel check read the same file at the same time (the second gets it from the page cache), and no other chunk reads it again. Calendar chunks cut shards: a monthly chunk reads 4-5 shards, and a week that crosses the month boundary is read (index and blocks) by two chunks. A weekly shard is usually far smaller than the free RAM, so it stays in the page cache while it is needed | `CHUNK` |

How much each gives depends on what limits your run - the [status page](#status-page) shows it: i2vm at ~100 % CPU means the decoder is the limit; a flat upload line near your link speed means the network; high "from disk" reads with low CPU mean the disk. Measured in a 2-core sandbox with VictoriaMetrics on the same machine (7.8 M points, one month, upload throttled to 100 Mbit, gzip): `PIPELINE` 16.0 s → 14.6 s. That setup shares the CPU between i2vm and VM, so a separate VM host shows more; read-ahead cannot be measured there (the data is in RAM).

| Stage | Limited by | Note |
|---|---|---|
| Reading TSM (native decoder) | Disk reads of the chunk's blocks; only files and blocks that overlap the chunk are read | No temp files |
| Check (`influxd export-lp` / `influx_inspect export`) | `influxd` decoding | Runs **in parallel** to the import (`PARALLEL_CHECK`): both read the same blocks at about the same time, so the second read comes from the page cache instead of the disk. Only the decoding costs extra (one more CPU core). `CHECK=native` or `off` make it cheaper |
| Sending (i2vm) | One request at a time | By design |
| VM parsing | CPU | Rarely the limit with a single sender |
| VM new series | Index creation for the first sample of each series | Mostly visible in the first chunk |
| VM disk | Background merges | Matters on SD cards / USB HDDs, not on SSDs |

Why the parallel check reads the disk only once: Linux keeps recently read file blocks in RAM (the page cache). Read one after the other, a whole chunk lies between the first and the second read of a block, and on a board with little RAM it has long been evicted - so the SD card is read twice. Read side by side, both readers are only a few blocks apart, and the second gets the block from RAM. It needs no extra memory in i2vm: the page cache uses RAM that is free anyway.

The one knob is `BATCH_BYTES` (default 8 MiB uncompressed per request). Larger batches mean fewer round trips; VictoriaMetrics accepts up to 64 MB per request by default (`-influx.maxRequestSize`).

## Resources

The numbers below are from 1.0 (export files + import + compare) and still describe `DECODER=influxd`. The native flow (1.1) needs no temp files at all, so its disk usage is zero and its RAM is the upload batch plus the check of one chunk. Measurements of the native flow on real data will follow here.

What i2vm itself needs on the machine with the InfluxDB data. Measured on one month with 100 series (50 sensors, one point per minute, each with a value and a string attribute like Home Assistant writes it): 2.16 M lines, 4.32 M points, 14 MB gzipped. Two-core x86 VM, mock VictoriaMetrics; expect roughly 2-3x the time on a Raspberry Pi 5.

| Step | CPU time | Peak RAM | Scales with |
|---|---|---|---|
| `inspect` / START detection | well under a second | small | number of series (reads only TSM indexes) |
| Export (`influxd inspect export-lp`) | depends on disk | `influxd`'s own, not measured | data volume |
| Import | 0.6 s | 13 MB | `BATCH_BYTES` (constant otherwise) |
| Compare | 10 s | 14 MB | points of the densest series per chunk (16 bytes each) |

Memory stays flat because everything is streamed: the export files line by line, VictoriaMetrics' answer series by series. The check keeps one small summary per series and chunk.

For comparison, the former Python version (0.x) needed 1.8 s / 57 MB for the import and 80 s / 35 MB for the compare of the same month.

With the parallel check (1.4), `influxd` / `influx_inspect` runs at the same time as the import instead of after it, so its memory is needed during the import too, and it uses a second CPU core. On a board with 1 GB RAM and a running InfluxDB that can be tight: stop InfluxDB, or set `PARALLEL_CHECK=false`. Send while decoding (1.7) adds one batch buffer (`BATCH_BYTES`, 8 MiB by default) and one thread; read-ahead uses page cache, not i2vm memory (`READ_AHEAD` MiB per reader, released by the kernel whenever RAM is needed). The chunk size hardly changes i2vm's own memory (the check keeps one small summary per series, not the points); a smaller `CHUNK` mainly means shorter steps to resume from and earlier results.

A running InfluxDB on the same board needs its own memory on top; it can be stopped for the migration (see [Only a data directory](#only-a-data-directory-no-running-influxdb)).

## Without Docker

Build the binary with Rust (1.80 or newer):

```bash
cargo build --release          # -> target/release/i2vm
```

```bash
# influxd (2.x data) or influx_inspect (1.x data) in PATH is only needed for CHECK=influxd
# (default) and DECODER=influxd; without it use CHECK=native or CHECK=off
./target/release/i2vm migrate --engine-path ~/.influxdbv2/engine --bucket-id <id> \
  --start 2023-01-01T00:00:00Z --end 2026-11-01T00:00:00Z \
  --vm-url http://localhost:8428 --vm-db home_assistant --export-dir ./export
```

For 1.x data: `--data-path /var/lib/influxdb/data --wal-path /var/lib/influxdb/wal --database home` instead of `--engine-path` / `--bucket-id`.

`inspect`, `import`, native `export` and `migrate --check native` don't need `influxd`, so they run anywhere the data directory or the export files are. `i2vm --help` and `i2vm <command> --help` list every option with its environment variable.

## The native decoder

i2vm reads InfluxDB's on-disk format itself:

| Part | Handled |
|---|---|
| TSM blocks | floats (Gorilla), integers and unsigned (zigzag + simple8b / RLE / raw), booleans, strings (snappy), timestamps (simple8b / RLE / raw); every block's CRC32 is verified |
| TSM index | streamed; files and blocks outside the chunk are skipped without reading them |
| Tombstones (deleted data) | all four file versions; deleted ranges are left out |
| WAL (data not yet compacted) | all value types; a partial last entry of the active segment is tolerated |
| InfluxDB still running | the file list is taken again before every chunk and all files of the chunk are opened at once, so a compaction that replaces files meanwhile does no harm (an open file stays readable on Linux) |

Its output is **identical to `influxd inspect export-lp`** (2.x) and **`influx_inspect export`** (1.x), byte for byte, which CI checks on every push (see [Tests](#tests)). That includes two behaviours you should know about, because export-lp has them too:

* Points that exist in several TSM files (before InfluxDB compacted them) are emitted once per file. With `-dedup.minScrapeInterval=1ms`, VictoriaMetrics keeps one of them.
* Delete entries that are still in the WAL are not applied. A delete is normally applied to the TSM files within minutes, so this only matters if you delete data and migrate right after.

## Upgrading from 2.7.0

* On a busy machine, the check could report points as missing that were only not visible yet, and stop the run. It looks again now. If you had that: run again with the same folder, the chunk is then only checked.
* From VictoriaMetrics: if you ran 2.7.0 with `CHECK=off`, run again without it. Single points at the edge of a week could be left out, and only the check noticed.
* From VictoriaMetrics: if 2.7.0 said that a selection has no points although it has, some of its series have no metric name. The others are copied now.
* An export folder used with another or an emptied target no longer counts as done: from VictoriaMetrics everything is compared again, from InfluxDB i2vm refuses.

## Upgrading from 2.6

* i2vm refuses to start if the data is older than the target's `-retentionPeriod` (unless `ALLOW_EXISTING=true`). Before, the check failed after the first chunk.

## Upgrading from 2.5

* Files InfluxDB has set aside (`.tsm.bad`) are imported with the rest. `ASIDE=off` is the behaviour of 2.5.
* Files at `/source` are told by their content now. If you had other InfluxDB files lying next to your loose `.tsm` files, they are imported too: look at `inspect` first.
* A chunk before a hole of a day or more ends with its data. The names of the chunks stay the same, so an export folder of 2.5 can be continued.
* Loose files on both sides of data VictoriaMetrics already has (e.g. two missing weeks) can be imported in one run.

## Upgrading from 2.4

* The window now ends at the last point of InfluxDB, even if `END` is later or not set. Live data after it no longer counts as `EXTRA_IN_VM`, and is no reason to refuse the import.
* The button *pause* of the page, which stopped its refresh, is called *freeze page*. *pause* now pauses the migration.

## Upgrading from 2.2

* i2vm refuses to import data VictoriaMetrics already holds ([Importing twice](#importing-twice)). If you import on top on purpose (e.g. with deduplication), set `ALLOW_EXISTING=true`.
* The image is based on plain Alpine and declares no volumes. If you used other tools of the InfluxDB image in it (`influx`), use the official image for that.
* Volumes with random names left behind by older versions: `docker volume ls -qf dangling=true` lists all volumes no container uses. Look at that list before you delete anything, it may include volumes you still need.

## Upgrading from 2.1

* The check is stricter: every hour is compared by fingerprints, and the tolerance went from 1e-9 to 1.1e-12. If you set `REL_TOL` yourself, consider removing it.
* `compare_report.csv` has one more column at the end, `differs_in`; new statuses `DIFF_TIME` and `DIFF_VALUE`.
* Chunks checked by an older version are not checked again by `migrate`. To do that, run `compare` with the same options.

## Upgrading from 2.0

* New: without a bucket on the command line, choose one or several in the page.
* The check no longer reports other data in the same VictoriaMetrics as `EXTRA_IN_VM`; a `MATCH` you set for that is not needed any more.
* `inspect` shows bucket names without the API.

## Upgrading from 1.9

* **Fixed: 1.8 and 1.9 could stop after the first chunk and still say "all series match".** It happened when the first chunk had no data, which with `CHUNK=shard` is the case for almost every bucket (START is midnight, the oldest point is later that day), and with calendar chunks for a month without data. If your report shows `0 / 0` series and `1 of … chunks done`, nothing is broken in your data: run it again.
* New: `SOURCE` for backups, loose `.tsm` files and any data folder.

## Upgrading from 1.8

* **New name**: the repository is now `influx_2_victoriametrics` (it was `influx_2_to_victoriametrics`), and the image is `ghcr.io/isarrider/influx_2_victoriametrics`. GitHub redirects the old links, but Docker does not: the old image stays at its last version, so change the image name in your commands and compose files. Volumes and export folders are not affected.
* The check is several times faster (see [Speed](#speed)); nothing to set.
* **Without a volume, `migrate` keeps its files in RAM** and a restarted container refuses to import a second time. With `-v <name>:/export` nothing changes.
* Timestamps in the log and `state.json` now carry their UTC offset; the status page shows browser time. `-e TZ=…` and the `/etc/localtime` mount are no longer needed.

## Upgrading from 1.7

* **`CHUNK=shard` is the new default** (one chunk per InfluxDB shard file). An export folder of an earlier run used `month` (or what you set): i2vm refuses to mix them, so either continue that folder with `-e CHUNK=month`, or start with a fresh folder (and a VictoriaMetrics without that data).
* **`UPLOAD_COMPRESSION=zstd` is the new default**; an older VictoriaMetrics that rejects it gets gzip automatically (one note in the log and on the page).
* The image no longer declares `VOLUME /export`: nothing is created behind your back. Mount a volume yourself when the folder should be kept (see [Status page](#status-page)).

## Upgrading from 1.6

* New: send while decoding (`PIPELINE=true`) and read-ahead hints (`READ_AHEAD=8` MiB), both on by default. `PIPELINE=false` / `READ_AHEAD=0` restore the 1.6 behaviour. Export folders and resume points from 1.6 work as they are (the line order of a chunk is unchanged).

## Upgrading from 1.5

* The status page moved from port 8080 to **4444**: publish `-p 4444:4444` (or set `STATUS_PORT=8080`).
* **`migrate` no longer exits by itself**: the page stays after the run until Ctrl+C / `docker stop` (`STATUS_KEEP=true` is the default now). Scripts and cron jobs: `STATUS_KEEP=false`.
* New: ⬇ download all (`/download/i2vm-export.tar.gz`), and updates every second.

## Upgrading from 1.4

* New: the live [status page](#status-page) on port 4444 (`STATUS_PORT`, `STATUS_BIND`, `STATUS_KEEP`), `i2vm serve`, and `status.json` in the export folder. Add `-p 4444:4444` to see it.
* **Changed: `migrate` no longer exits by itself** when the run is over - the page stays until Ctrl+C / `docker stop`. Scripts and cron jobs need `STATUS_KEEP=false`.

## Upgrading from 1.3

* New: InfluxDB 1.x as a source (`DATABASE`, `RETENTION_POLICY`, `DATA_PATH`, `WAL_PATH`, `INFLUX_VERSION`), clean stop on Ctrl+C / `docker stop` with exact resume, and the parallel check (`PARALLEL_CHECK`, on by default).
* `--init` in `docker run` is no longer needed for Ctrl+C to work (it does no harm either).
* An export folder from earlier versions keeps working; 2.x options are unchanged.

## Upgrading from 1.0

* `migrate` now uses the native decoder and streams, checking each chunk against `influxd`. For the 1.0 behaviour, set `DECODER=influxd`.
* An export directory from 1.0 keeps working: chunks done in 1.0 are skipped, and `compare` still uses their `.lp.gz` files.
* New: `CHECK`, `DECODER`, `UPLOAD_COMPRESSION`.

## Upgrading from 1.2

* New: `plan` (pre-check against data already in VictoriaMetrics) and the live page `progress.html`. Nothing else changes.

## Upgrading from 1.1

* New: `UPLOAD_COMPRESSION=zstd`, progress lines with ETAs, start/end/duration per chunk (log, `state.json`, HTML), summary at the end, a note when InfluxDB seems to be running, and the log file `i2vm.log` in the export folder. Nothing else changes.

## Upgrading from 0.x (Python)

1.0.0 is a rewrite in Rust with the same commands, options, environment variables, `state.json` format and reports. An export directory from 0.x can be reused as it is: chunks marked as exported/imported are skipped, and `compare` works on the existing `.lp.gz` files. The only visible change is in the start-up log line (`i2vm 1.0.0`).

## Image

* `ghcr.io/isarrider/influx_2_victoriametrics:latest` is built from `main` for `linux/amd64` and `linux/arm64` (Raspberry Pi 4/5, Rock 5).
* Version tags `vX.Y.Z` publish `X.Y.Z` and `X.Y`.
* Build it yourself, optionally matching your InfluxDB version (the export tool should be the same version as, or newer than, the InfluxDB that wrote the data):

  ```bash
  docker build --build-arg INFLUXDB_TAG=2.7-alpine --build-arg INFLUXDB1_TAG=1.11-alpine -t i2vm .
  ```

## Tests

On every push:

* **No WAL folder** (1.x): a copy of only `data/` must be migrated and checked by `influx_inspect`; a failing exporter must stop the run with its own message, and the next run must continue.
* **`SOURCE`** (both end-to-end tests): real backups made by InfluxDB 1.11 (portable and legacy), 2.7 and 2 (gzip and uncompressed), and a flat folder of loose TSM files with tombstones. The export from each, with our decoder and with `influxd`, must hold **exactly the points of the live data**; complete migrations from them must match too.
* **Files with any name**: all TSM files renamed to `.tsm.bad`, plus a second copy, a cut one and a note; the live data as gzipped line protocol; on 2.x also a real `influx query --raw`. Each must give **exactly the points of the live data**.
* **Set aside**: with one TSM file of a data folder renamed to `.bad`, the import must still give exactly the live data, with our decoder and with InfluxDB's exporter, and report the file as recovered; `ASIDE=off` and `ASIDE=only` must be its two parts.
* **Nothing overlooked**: a TSM file of its own and a copy lying next to the data folder must be named at the end, the copy as a copy.
* **VictoriaMetrics to VictoriaMetrics** ([`tests/vm2vm.sh`](tests/vm2vm.sh)): newest → v1.110 → newest again; the last one must hold **exactly the points of the first**. Also stopped halfway and continued without the folder, a part of the data first and then the rest, rules, a second run that adds what came later, the same folder with another target, a point alone at the edge of a week, line breaks in names and labels, a target with foreign points (refused), and a target without `-retentionPeriod` (refused).
* **Memory**: a paused run in fast forward (over two hours of samples, page open all the time) must stay below 60 MB in the container.
* **Choosing in the page**: started without a bucket, the list must have the right name (from `influxd.bolt`), time range and measurements; a start is refused without the page's header and for anything not in the list; stopped halfway, a new container must show the progress and resume; `BUCKET_ID` afterwards must not import anything again; unlabelled data must match next to labelled data.
* **Choosing and renaming**: with special characters in names and labels, for one series, and continued by live data; checked by `influxd`, and the resulting series are compared exactly.
* **Importing twice**: the same bucket without its folder must be refused, in the page and on the command line; with `ALLOW_EXISTING` the check must find the duplicates.
* **Stop button**: must end the run but not the program; started again from the list, the run must continue and match, without a volume.
* **Image**: must not declare volumes.
* **Gaps**: START before the oldest point and months without data must not stop a run.
* **Rust job**: `cargo fmt --check`, `cargo clippy -D warnings` and the unit tests (the check's fast path against the full parse on 200 000 random lines (escapes, strings, several fields, comments, CRLF), shard chunk boundaries and labels, upload with and without the sender thread against a mock VM incl. an upload error mid-run with an exact confirmed count, read-ahead range merging and window, status web server incl. refused paths and methods, /proc parsing, history downsampling, all TSM codecs incl. CRC check, tombstone versions, WAL incl. a partial last entry, Go float formatting, line-protocol parser and escaping, chunk boundaries, TSM index reader incl. truncated files, compare naming and statuses, state.json compatibility with 0.x, report formatting).
* **End-to-end**: [`tests/integration.sh`](tests/integration.sh) builds the Docker image and runs it against InfluxDB `2.7-alpine` and `2-alpine`:

  * it starts InfluxDB 2 and VictoriaMetrics, and writes three months of Home-Assistant-like data (floats, ints, bools, string fields, escaped tags, a measurement with a space, a series with a different tag set, sub-millisecond timestamps)
  * a predicate delete creates real tombstones, and a batch with tricky values (all types, escapes, float formats like `1e+21` and `1.5e-07`) is kept in the WAL
  * **decoder check**: our decoder and `influxd inspect export-lp` export the same window; after sorting, both must be **byte-identical**
  * `migrate` (native, checked against `influxd`, upload with **zstd**) with the engine volume mounted read-only **while InfluxDB is running**, START auto-detected → every series must be `OK`; the log must contain the summary and the note about the running InfluxDB, `state.json` the chunk times, the HTML report the summary
  * a second run must skip all chunks (resume)
  * `inspect` must list the bucket with the right time range and suggest its ID
  * `plan` against the empty VM must report `NOT_IN_VM` and no overlap; after the migration it must report `MATCH_DB`, suggest `VM_DB=home_assistant` and an `END` (overlap)
  * `progress.html` must be finished, contain the summary and no longer reload
  * **offline**: InfluxDB stopped, only the data directory, no API, no START, all defaults (`CHUNK=shard`, zstd) → START detected from the TSM files, one chunk per shard, every series `OK`, no zstd fallback, HTML report written
  * **guard**: `CHUNK=month` on that shard-filled folder must be refused
  * negative test: after one series is deleted in VM, `compare` must fail and report `MISSING_IN_VM`
  * **manipulated points**: a series is deleted and written back unchanged (must be `OK`), with two values swapped (`DIFF_VALUE`), and with one timestamp moved by 1 ms (`DIFF_TIME`) - count, sum, first and last are the same each time; `compare_points.csv` must list exactly the manipulated points

* **End-to-end InfluxDB 1.x**: [`tests/integration_v1.sh`](tests/integration_v1.sh) runs the same image against InfluxDB `1.11-alpine`:

  * the same data, written through the 1.x HTTP API, a second retention policy with one point, an InfluxQL `DELETE` (tombstones) and the WAL batch
  * **decoder check**: our decoder and `influx_inspect export` must be **byte-identical**, and the second retention policy must stay out
  * `inspect` must list database / retention policy with the right time range; `DATABASE` alone must be refused because of the two retention policies
  * `migrate` **stopped after 5000 lines** (test knob `I2VM_TEST_STOP_AFTER_LINES`) must exit with 130 and store `partial_lines`; the next run must continue with line 5001, check via `influx_inspect` **in parallel**, and every series must be `OK`
  * `compare` must work from `state.json` alone; **offline** with InfluxDB stopped, the sequential native check, `PIPELINE=false` and `READ_AHEAD=0` → every series `OK`
  * **status page**: `migrate` with the defaults (port 4444, `STATUS_KEEP=true`, `CHUNK=shard`) and the port published; one chunk per shard; `api/status` must report `finished`, every chunk `OK`, totals, configuration, summary, samples and process data; the page, the report download and the `.tar.gz` bundle (state, status, reports, log) must work, `../` and POST must be refused; `docker stop` must end it with exit code 0, and `status.json` must say `finished`
  * the page is opened in Chrome at 12 widths from 320 to 1280 px (`tests/page_width.py`): running, finished and with the list to choose from; nothing may stick out, and no script error may occur
  * **`i2vm serve`** on the finished folder mounted read-only must serve the same run from `status.json`
  * **no volume**: the page must say the files are in RAM and offer them for download, the container folder must hold only the marker, and the restarted container must refuse to import again; with a (simulated) full RAM disk the files must move and the report must stay complete
* The 2.x test also runs the parallel check (it's the default).

The image is published only when all of them pass.

**For 2.7.1, by hand**, with a script that shares no code with i2vm: 55 random data sets (odd names, NaN, ±Inf, huge and tiny values, gaps, points at chunk edges) copied from VictoriaMetrics to VictoriaMetrics; 28 runs killed or stopped up to 8 times each; 18 runs with cut connections or a server that went away; 25 kinds of damage on the way (single bits, lost, doubled and swapped data) plus 5 in the finished copy, all noticed; 45 000 series; 24 million points; a week of real PV data from InfluxDB files. No run said "all series match" when it was not so.

## License

MIT, see [LICENSE](LICENSE).
