# Production image: static binary on distroless.
# The build stage runs on the build host and cross-compiles for the target
# platform, so multi-arch builds (amd64 + arm64) don't need QEMU.
FROM --platform=$BUILDPLATFORM golang:1.27 AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -ldflags="-s -w" -o /out/waiting-room ./cmd/waiting-room

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/waiting-room /waiting-room
EXPOSE 8080 9090
USER nonroot:nonroot
ENTRYPOINT ["/waiting-room"]
