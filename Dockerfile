# syntax=docker/dockerfile:1
FROM --platform=linux/amd64 golang:1.24-bookworm AS build

WORKDIR /src

ARG GIT_SHA=unknown
ARG BUILD_TIME=unknown
ARG VERSION=dev

COPY go.mod go.sum ./
RUN HTTP_PROXY= HTTPS_PROXY= ALL_PROXY= http_proxy= https_proxy= all_proxy= \
  GOPROXY=https://proxy.golang.org,direct \
  go mod download

COPY cmd ./cmd
COPY internal ./internal
COPY docs/env ./docs/env

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath \
  -ldflags="-s -w -X github.com/evierinch/ccg-auto-scribe/internal/platform/version.GitSHA=${GIT_SHA} -X github.com/evierinch/ccg-auto-scribe/internal/platform/version.BuildTime=${BUILD_TIME} -X github.com/evierinch/ccg-auto-scribe/internal/platform/version.Version=${VERSION}" \
  -o /out/app ./cmd/ccg-auto-scribe

FROM --platform=linux/amd64 gcr.io/distroless/static-debian12:nonroot

WORKDIR /
COPY --from=build /out/app /app

ENV HOST=0.0.0.0
ENV PORT=3000

EXPOSE 3000
USER nonroot:nonroot
ENTRYPOINT ["/app"]
