FROM golang:1.27 AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY common/ ./common/
COPY consumer/ ./consumer/

ENV CGO_ENABLED=0
RUN go build -mod=readonly -o /consumer ./consumer/cmd

FROM alpine:3.20

COPY --from=build /consumer /consumer
COPY consumer/config.yaml /config.yaml
ENTRYPOINT ["/consumer", "-config", "/config.yaml"]
