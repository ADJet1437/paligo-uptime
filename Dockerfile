# One Dockerfile, two images: `docker build --target scheduler` / `--target worker`.
FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 go build -o /out/scheduler ./cmd/scheduler \
 && CGO_ENABLED=0 go build -o /out/worker ./cmd/worker

# distroless/static: no shell, no package manager, but CA certificates for HTTPS targets.
FROM gcr.io/distroless/static-debian12 AS scheduler
COPY --from=build /out/scheduler /scheduler
ENTRYPOINT ["/scheduler", "/targets/targets.txt"]

FROM gcr.io/distroless/static-debian12 AS worker
COPY --from=build /out/worker /worker
ENTRYPOINT ["/worker"]
