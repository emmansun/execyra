# syntax=docker/dockerfile:1

# Minimal runtime image for execyra-api (M1). The build context is the
# repository root; see deploy/compose/docker-compose.yml.
FROM golang:1.26.12-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/execyra-api ./cmd/execyra-api

FROM alpine:3.22
RUN apk add --no-cache ca-certificates && adduser -D -H -u 10001 execyra
COPY --from=build /out/execyra-api /usr/local/bin/execyra-api
USER 10001:10001
EXPOSE 8443
ENTRYPOINT ["/usr/local/bin/execyra-api"]
