# syntax=docker/dockerfile:1
# Task 3.3 (docs/04): relay image. Build needs a C toolchain for bundled
# SQLite, hence the full rust image in the build stage.
FROM rust:1-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY proto ./proto
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/build/target \
    cargo build --release -p ocn-relay && \
    cp target/release/ocn-relay /usr/local/bin/ocn-relay

FROM debian:bookworm-slim
RUN useradd --uid 1000 --system --create-home ocn \
    && mkdir -p /var/lib/ocn-relay \
    && chown ocn:ocn /var/lib/ocn-relay
COPY --from=build /usr/local/bin/ocn-relay /usr/local/bin/ocn-relay
USER ocn
WORKDIR /var/lib/ocn-relay
# Bake a default config whose data_dir is the declared volume; a first-run
# anonymous volume copies this content in, so `docker run ocn-relay` starts
# as-is. The default admin.bind stays loopback — override with a mounted
# config to scrape /metrics from outside the container.
RUN ocn-relay config init --data-dir /var/lib/ocn-relay
VOLUME /var/lib/ocn-relay
EXPOSE 4001/udp 4002/tcp
ENTRYPOINT ["ocn-relay"]
CMD ["run", "--config", "/var/lib/ocn-relay/config.toml"]
