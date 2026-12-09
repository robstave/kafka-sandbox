FROM golang:1.27.5-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
ARG GOPROXY
RUN --mount=type=secret,id=go_ca \
    if [ -f /run/secrets/go_ca ]; then \
      export SSL_CERT_FILE=/run/secrets/go_ca GIT_SSL_CAINFO=/run/secrets/go_ca; \
    fi; \
    go mod download
COPY . .
RUN CGO_ENABLED=0 go build -mod=readonly -trimpath -o /out/kafka-sandbox .

FROM alpine:3.23
COPY --from=build /out/kafka-sandbox /usr/local/bin/kafka-sandbox
USER 65534:65534
EXPOSE 8333
ENTRYPOINT ["/usr/local/bin/kafka-sandbox"]
