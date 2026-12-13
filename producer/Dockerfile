FROM golang:1.27 AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY common/ ./common/
COPY producer/ ./producer/

ENV CGO_ENABLED=0
RUN go build -mod=readonly -o /producer ./producer/cmd

FROM alpine:3.20

COPY --from=build /producer /producer
COPY producer/config.yaml /config.yaml
ENTRYPOINT ["/producer", "-config", "/config.yaml"]
