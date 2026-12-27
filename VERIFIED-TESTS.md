# Verified locally 2026-12-27

Go 1.25.5/Linux amd64. `go test -p 1 -count=1 -v ./...` PASS 4/4 and `go build -p 1 -buildvcs=false .` exit 0. Tests cover synthetic Codec8 and Codec8E binary frames including variable I/O framing, CRC/record count rejection, IMEI login over net.Pipe, GPS mapping and record count acknowledgment, unlisted IMEI rejection. No real device, tracking data, MQTT, network installation, Docker build, signed catalog or platform UI verified. IMEI is not cryptographic authentication; private authorized transport required.
