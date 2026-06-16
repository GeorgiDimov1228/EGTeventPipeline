# syntax=docker/dockerfile:1

# One Dockerfile builds either service; docker-compose passes SERVICE=service-a|service-b.
FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
ARG SERVICE
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
	CGO_ENABLED=0 go build -trimpath -o /out/app ./cmd/${SERVICE}

# Distroless static: tiny, no shell, runs as nonroot. Static binary (CGO off).
FROM gcr.io/distroless/static-debian12:nonroot AS run
COPY --from=build /out/app /app
ENTRYPOINT ["/app"]
