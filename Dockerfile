# Production image: static binary on distroless.
FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/waiting-room ./cmd/waiting-room

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/waiting-room /waiting-room
EXPOSE 8080 9090
USER nonroot:nonroot
ENTRYPOINT ["/waiting-room"]
