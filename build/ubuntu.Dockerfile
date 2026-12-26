FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
COPY go.mod ./
RUN test "$(go env GOVERSION)" = "go$(awk '$1 == "go" {print $2}' go.mod)"
COPY cmd/krunner-job/ ./cmd/krunner-job/
COPY internal/job/ ./internal/job/
RUN --network=none --mount=type=cache,target=/root/.cache/go-build \
    go build -mod=readonly -trimpath -ldflags="-s -w" -o /krunner-job ./cmd/krunner-job

FROM node:24.24.0-bookworm-slim@sha256:115c0283a4266dd3efe6c0cd3841738842d8fd66fb8b4fd2eebbaee2ff7d27b8 AS node
FROM moby/buildkit:v0.35.2@sha256:806a47f64ca083ba5729962932a9a5221cce2caf09948e20e671161835091f0c AS buildkit

FROM ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391 AS base
RUN apt-get update && apt-get install -y --no-install-recommends \
        bash ca-certificates coreutils curl findutils git grep gzip libatomic1 libstdc++6 sed tar \
    && rm -rf /var/lib/apt/lists/*

FROM base AS release-tools
ARG TARGETARCH
RUN <<'SH'
set -eu
case "$TARGETARCH" in
    amd64) crane_arch=x86_64 ;;
    arm) crane_arch=armv6 ;;
    *) crane_arch=$TARGETARCH ;;
esac
crane=go-containerregistry_Linux_${crane_arch}.tar.gz
helm=helm-v3.20.2-linux-${TARGETARCH}.tar.gz
cd /tmp
awk -v arch="$TARGETARCH" -v crane="$crane" -v helm="$helm" '
    $1 == arch { print $2 "  " crane; print $3 "  " helm; found = 1 }
    END { if (!found) exit 1 }
' > checksums <<'SUMS'
amd64   0ab7a1d6932a213aed964ce97666c3077fe691c8606413674a8b3e0b9ec4cda0 258e830a9e613c8a7a302d6059b4bb3b9758f2f3e1bb8ea0d707ce10a9a72fea
arm64   898c0cff975f898a33e8c4580bdafb0e7c02c7faa33374e946762f97c4ab7110 5ea2d6bc2cda3f8edf985e028809f5a9278f404fb8ab24044de9b7cb9b79a691
arm     cf9fa6a9a651c280257bb5ad506b369c50b7860d1f829ca6c4035b320c2cafbb a8a614c740399ff1ef32bcea6be6e4523f17e3376f9cf55c192cc48c8f2d1f19
ppc64le 023b7c31fa69d95050ed97fd12236c5270e98bd78a6310ffa66db8a7475f0d49 98bb26a2f3c0b0c1a50db3181dff192554e0c204a07427d98d6b01e259f23cbe
s390x   8be8fff9e8bff1e70382793a4adda34dbe97459b742ac887e6f23fb882e2115b 584dd77ef8096d6ef939a1822f72840e749fc8311b2b13ae94df5f786862a56b
riscv64 8a43be309c67a2ffd9af81357151f7000c86f60da99ac96a3eef9a9431e5aa57 957391d0710d72678acd09959b5dc77888cd007a78a4b99944d3b2fc7e1895ca
SUMS
curl -fsSL --retry 2 -o "$crane" "https://github.com/google/go-containerregistry/releases/download/v0.22.1/$crane"
curl -fsSL --retry 2 -o "$helm" "https://get.helm.sh/$helm"
sha256sum -c checksums
mkdir -p /tools/bin /tools/licenses /tmp/crane /tmp/helm
tar -xzf "$crane" -C /tmp/crane crane LICENSE
tar -xzf "$helm" -C /tmp/helm --strip-components=1 "linux-$TARGETARCH/helm" "linux-$TARGETARCH/LICENSE"
install -m 755 /tmp/crane/crane /tmp/helm/helm /tools/bin/
install -m 644 /tmp/crane/LICENSE /tools/licenses/LICENSE.crane
install -m 644 /tmp/helm/LICENSE /tools/licenses/LICENSE.helm
SH

FROM base
COPY --from=release-tools /tools/bin/ /usr/local/bin/
COPY --from=release-tools /tools/licenses/ /usr/share/licenses/forgejo-krunner/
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
