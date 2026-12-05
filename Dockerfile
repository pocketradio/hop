FROM golang:1.23-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/hop ./cmd/hop

FROM alpine:3.22

RUN adduser -D -u 10001 hop
WORKDIR /app
COPY --from=build /out/hop /app/hop
RUN mkdir -p /app/data/raw && chown -R hop:hop /app
USER hop
EXPOSE 9090
ENTRYPOINT ["/app/hop"]
