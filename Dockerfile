# Builds the taskq CLI and the example worker (used by the docker-compose
# "example" profile).
FROM golang:1.24-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/taskq ./cmd/taskq \
 && CGO_ENABLED=0 go build -trimpath -o /out/example-worker ./examples/worker

FROM alpine:3.20
COPY --from=build /out/taskq /out/example-worker /usr/local/bin/
ENTRYPOINT ["example-worker"]
