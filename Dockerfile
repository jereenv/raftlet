# Build the binary in a full Go image, then copy just the binary into a
# distroless base. The runtime image carries no shell and no package manager,
# so there is nothing in it but the program and its data directory.
FROM golang:1.26-alpine AS build

WORKDIR /src

# Copy the module files first so that dependency download is cached
# independently of the source, and only re-runs when the module graph changes.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# CGO is not needed, and disabling it produces a static binary that runs on a
# base image without a libc.
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/raftlet ./cmd/raftlet

# Stage the data directory here so it can be copied in with the right owner.
# Distroless has no shell, so there is no way to chown it in the final stage,
# and a volume mounted over a path that does not exist in the image is created
# owned by root, which the nonroot process cannot write to.
RUN mkdir -p /data

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=build /out/raftlet /usr/local/bin/raftlet
# 65532 is the uid of the distroless "nonroot" user.
COPY --from=build --chown=65532:65532 /data /data

# 9001 carries Raft messages between peers; 8001 serves clients.
EXPOSE 8001 9001

VOLUME ["/data"]
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/raftlet"]
