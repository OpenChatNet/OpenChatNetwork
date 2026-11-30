# Task 3.3 (docs/04): relay image. Build needs a C toolchain for bundled
# SQLite, hence the full rust image in the build stage. Written for the
# plain (legacy) builder on purpose: no BuildKit cache mounts, so this
# also builds on servers whose Docker has no buildx plugin. The price is
# a full recompile whenever a source file changes (about ten minutes on
# a small server).
FROM rust:1-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY proto ./proto
# Cargo loads every workspace member's manifest before it builds anything,
# so the desktop crate has to be present even though `-p ocn-relay` compiles
# nothing of it: the manifest plus a source file is all it needs. COPY
# copies a directory's contents, not the directory, hence the explicit
# destination for `src`.
COPY apps/ocn-desktop/src-tauri/Cargo.toml ./apps/ocn-desktop/src-tauri/
COPY apps/ocn-desktop/src-tauri/src ./apps/ocn-desktop/src-tauri/src
RUN cargo build --release -p ocn-relay && \
    cp target/release/ocn-relay /usr/local/bin/ocn-relay

FROM debian:bookworm-slim
RUN useradd --uid 1000 --system --create-home ocn \
    && mkdir -p /var/lib/ocn-relay \
    && chown ocn:ocn /var/lib/ocn-relay
COPY --from=build /usr/local/bin/ocn-relay /usr/local/bin/ocn-relay
USER ocn
WORKDIR /var/lib/ocn-relay
# Bake a default config whose data_dir is the declared volume; a fresh
# named volume copies this content in, so `docker run ocn-relay` starts
# as-is. The admin API only ever binds loopback (inside the container):
# query it with `docker exec ocn-relay ocn-relay status`, never publish 9090.
RUN ocn-relay config init --data-dir /var/lib/ocn-relay
VOLUME /var/lib/ocn-relay
EXPOSE 4001/udp 4002/tcp
ENTRYPOINT ["ocn-relay"]
CMD ["run", "--config", "/var/lib/ocn-relay/config.toml"]
