FROM rust:1.98.1-slim-bookworm@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730 AS builder
ENV RUSTUP_TOOLCHAIN=1.98.1
WORKDIR /workspace
RUN apt-get update && apt-get install --yes --no-install-recommends python3 \
    && rm -rf /var/lib/apt/lists/*
COPY . .
ARG CLYOTE_FEATURES=
ARG CLYOTE_OPS_FEATURES=
RUN sha256sum --check sources/image-manifest-allowlist.sha256 \
    && deploy/build-binaries.sh /out/bin
RUN mkdir -p /out/docs /out/manifests \
    && cp LICENSE NOTICE /out/docs/ \
    && python3 deploy/third-party-notices.py > /out/docs/THIRD_PARTY_NOTICES \
    && while read -r digest path; do \
        case "$digest" in ''|'#'*) continue ;; esac; \
        name="$(basename "$(dirname "$(dirname "$path")")")"; \
        cp "$path" "/out/manifests/$name.yaml" || exit 1; \
    done < sources/image-manifest-allowlist.sha256

FROM debian:bookworm-slim@sha256:734a72b3d6142a71993b4bc580ca01d8ca687f77a2c422d96a961d3376b179bc AS base
RUN apt-get update && apt-get install --yes --no-install-recommends ca-certificates passwd tini \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 65532 clyote \
    && useradd --uid 65532 --gid clyote --home-dir /home/clyote --create-home clyote
COPY --from=builder /out/bin/ /usr/local/bin/
COPY --from=builder /out/docs/ /usr/share/doc/clyote/
COPY --from=builder /out/manifests/ /usr/share/clyote/manifests/
LABEL org.opencontainers.image.licenses="Apache-2.0"
WORKDIR /home/clyote
USER clyote

FROM base AS ops
LABEL org.opencontainers.image.title="Clyote operations"
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/clyote-ops"]

FROM base AS runtime
LABEL org.opencontainers.image.title="Clyote"
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/clyote"]
