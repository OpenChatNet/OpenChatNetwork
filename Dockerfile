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
RUN useradd --uid 1000 --system --create-home ocn
COPY --from=build /usr/local/bin/ocn-relay /usr/local/bin/ocn-relay
USER ocn
VOLUME /var/lib/ocn-relay
EXPOSE 4001/udp 4002/tcp
ENTRYPOINT ["ocn-relay"]
CMD ["run", "--config", "/etc/ocn-relay/config.toml"]
