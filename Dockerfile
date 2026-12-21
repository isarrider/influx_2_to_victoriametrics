# i2vm - InfluxDB 2.x -> VictoriaMetrics migration with verification.
#
# Two stages:
#   1. build : cross-compile a static musl binary on the build machine (cargo-zigbuild),
#              for amd64 and arm64 without slow QEMU emulation
#   2. final : the official InfluxDB 2 image (so `influxd inspect export-lp` is the real thing)
#              plus the single i2vm binary - no Python, no other runtime
#
# Pick the InfluxDB tag matching (or newer than) the version that wrote your data:
#   docker build --build-arg INFLUXDB_TAG=2.7-alpine -t i2vm .
ARG INFLUXDB_TAG=2-alpine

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
FROM influxdb:${INFLUXDB_TAG}

COPY --from=build /i2vm /usr/local/bin/i2vm
RUN mkdir -p /export && i2vm --version

ENV EXPORT_DIR=/export \
    ENGINE_PATH=/var/lib/influxdb2/engine

LABEL org.opencontainers.image.title="influx_2_to_victoriametrics" \
      org.opencontainers.image.description="Migrate InfluxDB 2.x data to VictoriaMetrics (export-lp, import, per-series compare)" \
      org.opencontainers.image.source="https://github.com/isarrider/influx_2_to_victoriametrics" \
      org.opencontainers.image.licenses="MIT"

VOLUME ["/export"]
WORKDIR /export

# Replace the InfluxDB server entrypoint: this image only runs the migration tool.
ENTRYPOINT ["i2vm"]
CMD ["migrate"]
