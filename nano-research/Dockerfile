# nano-research multi-stage Dockerfile.
#
# Build stage uses the Go workspace at /src to compile the HTTP service +
# Temporal worker as static arm64 binaries (CGO_ENABLED=0). Runtime stage
# ships a thin alpine image with gnuplot + tectonic preinstalled so the
# FIGURE_GEN and WRITING activities can shell out without extra layers.
#
# Build context must be the evo monorepo root so the workspace replace
# directives (core/, etc.) resolve. Example:
#   docker buildx build --platform linux/arm64 \
#       -f nano-research/Dockerfile -t evo-nano-research:arm64 .

FROM golang:1.25-alpine AS build
WORKDIR /src
COPY . .
ENV CGO_ENABLED=0 GOOS=linux
RUN go build -trimpath -ldflags='-s -w' -o /out/nano-research ./nano-research/cmd/nano-research
RUN go build -trimpath -ldflags='-s -w' -o /out/nano-research-worker ./nano-research/cmd/nano-research-worker

FROM alpine:3.21
RUN apk add --no-cache ca-certificates gnuplot tectonic rsync openssh-client && \
    addgroup -S nano && adduser -S nano -G nano && \
    mkdir -p /var/lib/nano-research && chown -R nano:nano /var/lib/nano-research
USER nano
WORKDIR /home/nano
COPY --from=build /out/nano-research /usr/local/bin/nano-research
COPY --from=build /out/nano-research-worker /usr/local/bin/nano-research-worker
EXPOSE 7378
HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -qO- http://localhost:7378/healthz || exit 1
ENTRYPOINT ["/usr/local/bin/nano-research"]
