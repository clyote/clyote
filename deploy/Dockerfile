FROM rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730 AS builder
ENV RUSTUP_TOOLCHAIN=1.98.1
WORKDIR /workspace
RUN apt-get update && apt-get install --yes --no-install-recommends python3 \
    && rm -rf /var/lib/apt/lists/*

# The manifests of the workspace with an empty program for every target (deploy/dependency-skeleton.py).
FROM builder AS skeleton
COPY . .
RUN python3 deploy/dependency-skeleton.py /skeleton

# DuckDB compiled from source into a static library (deploy/build-duckdb.sh). It is empty when
# CLYOTE_FEATURES leaves DuckDB out. The C++ compiler stays in this stage.
FROM builder AS duckdb
ARG CLYOTE_FEATURES=
RUN apt-get update && apt-get install --yes --no-install-recommends ca-certificates cmake g++ git ninja-build \
    && rm -rf /var/lib/apt/lists/*
COPY deploy/build-duckdb.sh /usr/local/bin/build-duckdb.sh
RUN build-duckdb.sh /opt/duckdb

FROM builder AS compiled
ARG CLYOTE_FEATURES=
ENV DUCKDB_LIB_DIR=/opt/duckdb
# The dependency layer: it is reused until a manifest, the lock file or a target changes.
COPY --from=skeleton /skeleton/ ./
COPY --from=duckdb /opt/duckdb /opt/duckdb
RUN deploy/build-binaries.sh /tmp/skeleton-bin && rm -rf /tmp/skeleton-bin
COPY . .
# Cargo compares modification times: every file of the context has to be newer than the empty
# programs built above, or their artifacts would be taken for the real ones.
RUN find . -path ./target -prune -o -type f -exec touch {} + \
    && sha256sum --check sources/image-manifest-allowlist.sha256 \
    && deploy/build-binaries.sh /out/bin
RUN mkdir -p /out/docs /out/manifests \
    && cp LICENSE NOTICE /out/docs/ \
    && python3 deploy/third-party-notices.py > /out/docs/THIRD_PARTY_NOTICES \
    && while read -r digest path; do \
        case "$digest" in ''|'#'*) continue ;; esac; \
        name="$(basename "$(dirname "$(dirname "$path")")")"; \
        cp "$path" "/out/manifests/$name.yaml" || exit 1; \
    done < sources/image-manifest-allowlist.sha256

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c AS base
RUN apt-get update && apt-get install --yes --no-install-recommends ca-certificates passwd tini \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 65532 clyote \
    && useradd --uid 65532 --gid clyote --home-dir /home/clyote --create-home clyote
COPY --from=compiled /out/bin/ /usr/local/bin/
COPY --from=compiled /out/docs/ /usr/share/doc/clyote/
COPY --from=compiled /out/manifests/ /usr/share/clyote/manifests/
LABEL org.opencontainers.image.licenses="Apache-2.0"
LABEL org.opencontainers.image.description="Extract, load, transform and enrich data from APIs, databases and files. One CLI, YAML files, an MCP server."
WORKDIR /home/clyote
USER clyote

FROM base AS runtime
LABEL org.opencontainers.image.title="Clyote"
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/clyote"]
