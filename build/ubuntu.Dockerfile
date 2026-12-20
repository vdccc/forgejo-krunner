FROM golang:1.26.12-bookworm@sha256:3b99e9aac875be108f84977411858dff8155b1ee26f154a4c025139f7b3353ff AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
COPY go.mod ./
COPY cmd/krunner-job/ ./cmd/krunner-job/
COPY internal/job/ ./internal/job/
RUN --network=none --mount=type=cache,target=/root/.cache/go-build \
    go build -mod=readonly -trimpath -ldflags="-s -w" -o /krunner-job ./cmd/krunner-job

FROM node:24.24.0-bookworm-slim@sha256:115c0283a4266dd3efe6c0cd3841738842d8fd66fb8b4fd2eebbaee2ff7d27b8 AS node
FROM moby/buildkit:v0.35.2@sha256:806a47f64ca083ba5729962932a9a5221cce2caf09948e20e671161835091f0c AS buildkit

FROM ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391
RUN apt-get update && apt-get install -y --no-install-recommends \
        bash ca-certificates coreutils curl findutils git grep gzip libatomic1 libstdc++6 sed tar \
    && rm -rf /var/lib/apt/lists/*
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=buildkit /usr/bin/buildctl /usr/local/bin/buildctl
COPY --from=build /krunner-job /usr/local/bin/krunner-job
COPY LICENSE THIRD_PARTY.md /usr/share/licenses/forgejo-krunner/
COPY --from=build /usr/local/go/LICENSE /usr/share/licenses/forgejo-krunner/LICENSE.go
COPY --from=node /usr/local/LICENSE /usr/share/licenses/forgejo-krunner/LICENSE.node
COPY --from=build /usr/share/common-licenses/Apache-2.0 /usr/share/licenses/forgejo-krunner/LICENSE.buildkit
ENV HOME=/shared/home PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
USER 1000:1000
CMD ["/bin/sleep", "infinity"]
