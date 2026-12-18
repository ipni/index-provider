FROM golang:1.27-trixie AS build
# Let go.mod's toolchain line pull a newer patch toolchain if this image is older.
ENV GOTOOLCHAIN=auto

WORKDIR /go/src/provider

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -o /go/bin/provider ./cmd/provider

FROM gcr.io/distroless/static-debian13
COPY --from=build /go/bin/provider /usr/local/
ENTRYPOINT ["/usr/local/provider"]
CMD ["daemon"]
