FROM golang:1.23-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY cmd ./cmd
COPY internal ./internal
ARG SERVICE
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /service ./cmd/${SERVICE}

FROM alpine:3.22
RUN apk add --no-cache ca-certificates
COPY --from=builder /service /service
USER 65532:65532
ENTRYPOINT ["/service"]
