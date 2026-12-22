# i2vm - InfluxDB 1.x / 2.x -> VictoriaMetrics migration with verification.
#
# Two stages:
#   1. build : cross-compile a static musl binary on the build machine (cargo-zigbuild),
#              for amd64 and arm64 without slow QEMU emulation
#   2. final : plain Alpine with `influxd` from the official InfluxDB 2 image (so
#              `influxd inspect export-lp` is the real thing), `influx_inspect` from the official
#              InfluxDB 1.x image (the independent check for 1.x data) and the single i2vm
#              binary - no Python, no other runtime
#
# Why not simply FROM influxdb: that image declares VOLUME /var/lib/influxdb2 /etc/influxdb2,
# and a child image cannot take that back. Docker then creates a volume with a random name for
# each of the two that is not mounted, on every start.
#
# Pick the InfluxDB tags matching (or newer than) the versions that wrote your data:
#   docker build --build-arg INFLUXDB_TAG=2.7-alpine --build-arg INFLUXDB1_TAG=1.11-alpine -t i2vm .
ARG INFLUXDB_TAG=2-alpine
ARG INFLUXDB1_TAG=1.11-alpine

# The InfluxDB images, only to copy influxd / influx_inspect from (Alpine based, like the final stage)
FROM influxdb:${INFLUXDB_TAG} AS influxdb2
FROM influxdb:${INFLUXDB1_TAG} AS influxdb1

# ---------------------------------------------------------------------------------------------
FROM --platform=$BUILDPLATFORM rust:1-bookworm AS build
ARG TARGETARCH

# zig acts as the C cross-compiler/linker for the musl targets (needed by ring/rustls)
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3-pip \
 && rm -rf /var/lib/apt/lists/* \
 && pip3 install --no-cache-dir --break-system-packages ziglang cargo-zigbuild

# Docker platform -> Rust target (TARGETARCH is empty with the legacy builder: use the host arch)
RUN arch="${TARGETARCH:-$(dpkg --print-architecture)}"; \
    case "$arch" in \
      amd64) echo x86_64-unknown-linux-musl ;; \
      arm64) echo aarch64-unknown-linux-musl ;; \
      *) echo "unsupported architecture: $arch" >&2; exit 1 ;; \
    esac > /rust-target \
 && rustup target add "$(cat /rust-target)"

WORKDIR /src
# dependencies first, so they are cached when only the sources change
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs \
 && cargo zigbuild --release --locked --target "$(cat /rust-target)" \
 && rm -rf src
COPY src ./src
RUN touch src/main.rs \
 && cargo zigbuild --release --locked --target "$(cat /rust-target)" \
 && cp "target/$(cat /rust-target)/release/i2vm" /i2vm

# ---------------------------------------------------------------------------------------------
FROM alpine:3

# certificates for https:// targets, time zones for TZ
RUN apk add --no-cache ca-certificates tzdata

COPY --from=influxdb2 /usr/local/bin/influxd /usr/local/bin/influxd
COPY --from=build /i2vm /usr/local/bin/i2vm
COPY --from=influxdb1 /usr/bin/influx_inspect /usr/local/bin/influx_inspect
# fail the build if a copied binary cannot run here (missing library, wrong architecture)
RUN mkdir -p /export && i2vm --version && influxd version && influx_inspect help >/dev/null

# 2.x data mounted at /var/lib/influxdb2, 1.x data at /var/lib/influxdb (DATA_PATH / WAL_PATH)
ENV EXPORT_DIR=/export \
    ENGINE_PATH=/var/lib/influxdb2/engine

LABEL org.opencontainers.image.title="influx_2_victoriametrics" \
      org.opencontainers.image.description="Migrate InfluxDB 1.x / 2.x data to VictoriaMetrics with a per-series check" \
      org.opencontainers.image.source="https://github.com/isarrider/influx_2_victoriametrics" \
      org.opencontainers.image.licenses="MIT"

# No VOLUME for /export: mount one yourself (-v name:/export) to be able to resume, or to keep
# the files (i2vm.log history, `i2vm serve` later). Without it migrate keeps its files in RAM
# (/dev/shm) and the status page offers them for download.
# read-only status page of migrate / serve (STATUS_PORT); publish with -p 4444:4444
EXPOSE 4444
WORKDIR /export

ENTRYPOINT ["i2vm"]
CMD ["migrate"]
