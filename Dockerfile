FROM golang:1.22-alpine AS builder

WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /out/d2os ./cmd/node

FROM scratch
COPY --from=builder /out/d2os /d2os
ENTRYPOINT ["/d2os"]
