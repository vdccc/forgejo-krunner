FROM golang:1.27.5-bookworm@sha256:d545147393d9f53226bb60624f0f53a6173493c9d3eb456ec800e15b9152036e AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
COPY go.mod go.sum ./
RUN test "$(go env GOVERSION)" = "go$(awk '$1 == "go" {print $2}' go.mod)"
COPY cmd/forgejo-krunner/ ./cmd/forgejo-krunner/
COPY cmd/forgejo-krunner-controller/ ./cmd/forgejo-krunner-controller/
COPY internal/ ./internal/
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -mod=readonly -trimpath -ldflags="-s -w" -o /forgejo-krunner ./cmd/forgejo-krunner
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    go build -mod=readonly -trimpath -ldflags="-s -w" -o /forgejo-krunner-controller ./cmd/forgejo-krunner-controller
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build <<'EOF'
set -eu
go list -mod=readonly -deps -f '{{with .Module}}{{if not .Main}}{{.Dir}}{{end}}{{end}}' ./cmd/forgejo-krunner ./cmd/forgejo-krunner-controller > /tmp/modules
sort -u -o /tmp/modules /tmp/modules
mkdir /licenses
cd /go/pkg/mod
while read -r dir; do
    test -n "$dir" || continue
    find "${dir#/go/pkg/mod/}" -maxdepth 1 -type f \
        \( -iname 'license*' -o -iname 'notice*' -o -iname 'copying*' \) \
        -exec cp --parents -t /licenses {} +
done < /tmp/modules
EOF

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /forgejo-krunner /usr/local/bin/forgejo-krunner
COPY --from=build /forgejo-krunner-controller /usr/local/bin/forgejo-krunner-controller
COPY LICENSE THIRD_PARTY.md /usr/share/licenses/forgejo-krunner/
COPY --from=build /usr/local/go/LICENSE /usr/share/licenses/forgejo-krunner/LICENSE.go
COPY --from=build /licenses/ /usr/share/licenses/forgejo-krunner/modules/
USER 1000:1000
ENTRYPOINT ["/usr/local/bin/forgejo-krunner"]
