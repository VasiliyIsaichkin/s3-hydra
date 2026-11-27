# syntax=docker/dockerfile:1
FROM docker.io/oven/bun:1.4.4-slim@sha256:1846adf22496bd711036aae8be147e57bdebbaea2e5264e3e0b5af1db187d9a4 AS web
WORKDIR /work
COPY package.json bun.lock ./
COPY tools/formatter/package.json tools/formatter/package.json
COPY ui/package.json ui/package.json
RUN bun install --frozen-lockfile --ignore-scripts
COPY ui/index.html ui/vite.config.ts ui/tsconfig.json ui/
COPY ui/generated ui/generated
COPY ui/src ui/src
RUN bun run check:ui && bun run build:ui

FROM docker.io/library/rust:1.99.1-slim-trixie@sha256:f6c4a35d21dbb3c89d7a8d056c193e94fc09037f2b58dd858b09c39a47dd02d7 AS build
WORKDIR /work
RUN apt-get update && apt-get install -y --no-install-recommends build-essential ca-certificates cmake git pkg-config \
    && rm -rf /var/lib/apt/lists/*
ENV CARGO_BUILD_JOBS=2 \
    CARGO_NET_GIT_FETCH_WITH_CLI=true \
    RUSTFLAGS="--remap-path-prefix=/work=."
COPY Cargo.toml Cargo.lock rust-toolchain.toml build.rs build_ui.rs ./
COPY docs/contracts/replication.proto docs/contracts/replication.proto
COPY docs/contracts/P14-acceptance-cases.json docs/contracts/P14-acceptance-cases.json
COPY migrations migrations
COPY src src
COPY --from=web /work/ui/dist ui/dist
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,target=/work/target,sharing=locked \
    cargo build --release --locked --features embedded-ui && install -D target/release/s3-hydra /out/s3-hydra

FROM docker.io/library/debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/s3-hydra /usr/local/bin/s3-hydra
COPY LICENSE docs/licenses/THIRD-PARTY-NOTICES.txt /usr/share/doc/s3-hydra/
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/s3-hydra"]
