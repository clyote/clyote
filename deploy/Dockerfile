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

# The runtime is distroless: glibc and the certificate authorities, no shell and no package manager.
# What clyote needs besides comes from the pinned Debian image of the same release: libgcc_s, which
# the executable links, and tini, its init. Their dpkg entries come with them, so that a scanner of
# the image sees both. This stage also holds the accounts of the image.
FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979 AS system
RUN apt-get update && apt-get install --yes --no-install-recommends tini \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /rootfs/etc /rootfs/usr/bin /rootfs/var/lib/dpkg/status.d /home-directory/clyote \
    && cp --parents "$(find /usr/lib -name libgcc_s.so.1)" /rootfs \
    && cp /usr/bin/tini-static /rootfs/usr/bin/tini \
    && cp --parents /usr/share/doc/tini/copyright /usr/share/doc/gcc-14-base/copyright /rootfs \
    && for package in libgcc-s1 tini; do \
        dpkg-query --status "$package" > "/rootfs/var/lib/dpkg/status.d/$package" || exit 1; \
    done \
    && printf '%s\n' \
        'root:x:0:0:root:/root:/sbin/nologin' \
        'nobody:x:65534:65534:nobody:/nonexistent:/sbin/nologin' \
        'clyote:x:65532:65532:clyote:/home/clyote:/sbin/nologin' > /rootfs/etc/passwd \
    && printf '%s\n' 'root:x:0:' 'nobody:x:65534:' 'clyote:x:65532:' > /rootfs/etc/group

# Everything of the image but Clyote: what a scanner of the image reads (supply-chain.yml).
FROM gcr.io/distroless/base-nossl-debian13:nonroot@sha256:a6d287ece9070d33e24682f426e24c95f3ee30ca5a5ffc0826d6be87aba0441b AS rootfs
COPY --from=system /rootfs/ /
COPY --from=system --chown=65532:65532 /home-directory/ /home/

FROM rootfs AS base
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
