FROM golang:1.25.5-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -buildvcs=false -trimpath -ldflags="-s -w" -o /out/teltonika .

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /out/teltonika /usr/local/bin/teltonika
USER 10001:10001
EXPOSE 9001 9002
ENTRYPOINT ["/usr/local/bin/teltonika"]
