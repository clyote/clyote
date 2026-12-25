# The image of the Kubernetes check: the small-profile binary built by the workflow job, on the
# Ubuntu release the hosted runner builds on (a binary built on a newer glibc may not start on the
# base image of deploy/Dockerfile). A test image only: it carries none of the notices, manifests or
# digests of the release image. The build context holds this file and the binary `clyote`.
FROM ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09
RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates tini \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 65532 clyote \
    && useradd --uid 65532 --gid clyote --home-dir /home/clyote --create-home clyote
COPY clyote /usr/local/bin/clyote
USER clyote
WORKDIR /home/clyote
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/clyote"]
