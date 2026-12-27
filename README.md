# Teltonika AVL (Codec8 / 8 Extended TCP)

Apache-2.0 candidate, for monitoring pre-authorized fleet/assets. Implements TCP 15-digit ASCII IMEI handshake and AVL data packet framing (CRC-16/IBM); both Codec8 and Codec8 Extended record count, fixed/variable IO framing and GPS fields; acknowledges safely parsed record count after publication for fresh records. IO values are deliberately discarded (model-specific). GPS lat/lon, speed km/h, altitude, course and satellite count mapped to ThingsPanel for fresh valid fixes only. No Codec12/13/14/16, UDP, commands, vehicle control or remote configuration. Old timestamps outside 2 hours or >5 minutes future are discarded; out-of-order/duplicate timestamps per active connection are ignored. For stale/no satellite data, do not infer location.

## Authorization and deployment

IMEI is not authentication. Plain-text vendor protocol must traverse an authenticated private network under owner control; do not expose it on the Internet. Default listener loopback; non-loopback requires explicit `TRACKER_PRIVATE_NETWORK_APPROVED=yes` from admin. Set `TRACKER_ALLOWLIST_JSON` to map individually authorized tracker IMEIs to unique pre-provisioned ThingsPanel device numbers (synthetic example `{"123456789012345":"fleet-demo"}`). No auto-enrollment, tenant discovery or secrets in repository. Managed SDK DeviceConfig lookup must match the device number; MQTT uses only bound device credentials. Duplicate concurrent sessions rejected. No monitoring people without informed consent, minimize retention and restrict account access.

Tests: `go test ./...` and `go build -buildvcs=false .`. Local net.Pipe simulator test checks actual binary frames, handshake and delivery acknowledgements. Dockerfile/manifest/catalog require real image/digest, signed install, private network and target platform verification. No actual fleet connected.

Official [Teltonika AVL protocol](https://wiki.teltonika-gps.com/view/Teltonika_AVL_Protocols). License subject to maintainer confirmation of SDK and third-party dependency terms.
