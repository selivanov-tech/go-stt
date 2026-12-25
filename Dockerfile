# syntax=docker/dockerfile:1
# The service image: a static binary on a distroless base, non-root.
# Build: make image

# The compiler runs on the build machine's own platform and cross-compiles.
FROM --platform=$BUILDPLATFORM golang:1.26-alpine@sha256:4d2cf55d41880773be5cf6ad35fbdd53d3555d44e476a7892594482eac973bbe AS build
WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal
ARG TARGETOS TARGETARCH
ARG APP_VERSION=dev
ARG BUILD_TIME=unknown
ENV CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH
RUN go build -trimpath -ldflags "-s -w \
    -X github.com/selivanov-tech/go-stt/internal/buildinfo.Commit=$APP_VERSION \
    -X github.com/selivanov-tech/go-stt/internal/buildinfo.BuildTime=$BUILD_TIME" \
    -o /out/go-stt ./cmd/server
RUN go build -trimpath -ldflags "-s -w" -o /out/tg-bot ./cmd/tg-bot

FROM gcr.io/distroless/static-debian13:nonroot@sha256:8ce6dd87e9823c5b48dcfb2c8604714ccb351ce59607327bcc4957448da279b5
COPY --from=build /out/go-stt /go-stt
# The Telegram bot is a second program in the same image: run it as its own container
# with the entrypoint /tg-bot and the health check off (it opens no port).
COPY --from=build /out/tg-bot /tg-bot
USER 65532:65532
EXPOSE 8080
# STT_ADDR is not set here: the default is loopback, so whoever runs the container
# decides to open the port with STT_ADDR=0.0.0.0:8080, which also needs STT_TOKENS
# or STT_TOKENS_FILE.
HEALTHCHECK --interval=30s --timeout=3s --start-period=5s CMD ["/go-stt", "healthcheck"]
ENTRYPOINT ["/go-stt"]
