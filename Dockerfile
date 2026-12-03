FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/ ./cmd/safekeeper ./cmd/pageserver ./cmd/controlplane ./cmd/naon

FROM alpine:3.22
COPY --from=build /out/ /usr/local/bin/
WORKDIR /data
