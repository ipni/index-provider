FROM golang:1.27-trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS build
# Let go.mod's toolchain line pull a newer patch toolchain if this image is older.
ENV GOTOOLCHAIN=auto

WORKDIR /go/src/provider

# The runtime image has no shell, so make its configuration directory here.
RUN mkdir -p -m 0700 /out/data/index-provider

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -o /go/bin/provider ./cmd/provider

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build --chown=65532:65532 /out/data /data
ENV PROVIDER_PATH=/data/index-provider
COPY --from=build /go/bin/provider /usr/local/
USER 65532:65532
ENTRYPOINT ["/usr/local/provider"]
CMD ["daemon"]
