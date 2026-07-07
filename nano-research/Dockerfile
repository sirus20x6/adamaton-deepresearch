# nano-research multi-stage Dockerfile.
#
# Compiles the HTTP service (nano-research) AND the Temporal worker
# (nano-research-worker) into the same image; entrypoint differs per
# compose service. Runtime stage ships gnuplot + tectonic + rsync +
# openssh-client so FIGURE_GEN / WRITING / EXECUTION activities can
# shell out without extra layers.
#
# Build context MUST be the umbrella root (bin/adam ship sets it to "."),
# because nano-research/go.mod uses replace directives like ../../core
# that point at sibling sub-repos. --platform=$BUILDPLATFORM pins this
# stage to the workstation's native arch (amd64); GOARCH=$TARGETARCH
# cross-compiles to whatever the runtime image will be. Without that pin
# every Go syscall runs through qemu-aarch64-static and the build takes
# 30+ min instead of ~30s. Pattern mirrored from platform/plugin-host.
FROM --platform=$BUILDPLATFORM golang:1.25-trixie AS build
ARG TARGETARCH
WORKDIR /src
# Copy every sub-repo + go.work so workspace mode resolves the union of
# all member go.mods. Without workspace mode, nano-research/go.sum is
# missing entries for deps pulled in transitively by other modules.
COPY go.work go.work.sum* ./
COPY core ./core
COPY knowledge ./knowledge
COPY deepresearch ./deepresearch
COPY delegator ./delegator
COPY evolve ./evolve
COPY platform ./platform
# knowledge/r2g/go.mod (and reindex) replace github.com/sirus20x6/ztok-go
# with ../../ztok/bindings/go — workspace-mode module loading reads that
# go.mod even for CGO_ENABLED=0 builds that never link libztok, so the
# binding module must exist in the build context. ztok is a real dir at
# the umbrella root (not a submodule); only the Go binding is needed here.
COPY ztok/bindings/go ./ztok/bindings/go

RUN CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags='-s -w' \
    -o /out/nano-research ./deepresearch/nano-research/cmd/nano-research
RUN CGO_ENABLED=0 GOOS=linux GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags='-s -w' \
    -o /out/nano-research-worker ./deepresearch/nano-research/cmd/nano-research-worker

FROM alpine:3.21
RUN apk add --no-cache ca-certificates gnuplot tectonic rsync openssh-client tzdata && \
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
