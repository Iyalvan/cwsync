# build natively and cross-compile, so an arm64 laptop builds the amd64 image without emulation
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build
ARG TARGETOS TARGETARCH
WORKDIR /src
# modules first, so the download layer is reused until go.mod or go.sum change
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-s -w" -o /out/cwsync .

FROM alpine:3.24
RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -S cwsync && adduser -S -G cwsync cwsync
COPY --from=build /out/cwsync /usr/local/bin/cwsync
USER cwsync
ENV CONFIG_PATH=/local/config.yaml
ENTRYPOINT ["/usr/local/bin/cwsync"]
