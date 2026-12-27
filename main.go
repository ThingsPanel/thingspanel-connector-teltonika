package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	sdk "github.com/thingspanel/device-connector-sdk-go"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

type publisher interface {
	Publish(context.Context, string, map[string]any) error
}
type tracker struct {
	info     sdk.ConnectorInfo
	platform *sdk.PlatformClient
	allow    map[string]string
	active   sync.Mutex
	sessions map[string]bool
}

var digits = regexp.MustCompile("^[0-9]{15}$")
var tpNumber = regexp.MustCompile("^[a-zA-Z0-9_.-]{1,96}$")

func parseAllow(raw string) (map[string]string, error) {
	var out map[string]string
	if json.Unmarshal([]byte(raw), &out) != nil || len(out) == 0 || len(out) > 5000 {
		return nil, errors.New("TRACKER_ALLOWLIST_JSON must be a nonempty map of approved 15-digit IDs to provisioned ThingsPanel device numbers (max 5000)")
	}
	used := map[string]bool{}
	for id, v := range out {
		if !digits.MatchString(id) || !tpNumber.MatchString(v) || used[v] {
			return nil, errors.New("invalid or duplicate tracker authorization mapping")
		}
		used[v] = true
	}
	return out, nil
}
func (c *tracker) FormConfig(context.Context) (sdk.FormConfig, error) {
	return sdk.FormConfig{Schema: map[string]any{"type": "object", "properties": map[string]any{}, "description": "Use admin-approved allowlist and provisioned device numbers."}}, nil
}
func (c *tracker) ListDevices(_ context.Context, req sdk.DeviceListRequest) (sdk.DeviceListResponse, error) {
	// Do not expose fleet-wide IDs from a tenant-facing API. Devices are provisioned manually.
	return sdk.DeviceListResponse{List: []sdk.DiscoveredDevice{}}, nil
}
func (c *tracker) claim(id string) (string, func(), bool) {
	n, ok := c.allow[id]
	if !ok {
		return "", nil, false
	}
	c.active.Lock()
	defer c.active.Unlock()
	if c.sessions[id] {
		return "", nil, false
	}
	c.sessions[id] = true
	return n, func() { c.active.Lock(); delete(c.sessions, id); c.active.Unlock() }, true
}
func (c *tracker) Publish(ctx context.Context, device string, data map[string]any) error {
	if c.info.BackendURL == "" || c.info.MQTTBroker == "" || c.info.RuntimeToken == "" {
		return errors.New("managed platform and MQTT required")
	}
	raw, e := c.platform.DeviceConfig(ctx, "", "", device)
	if e != nil {
		return errors.New("device lookup failed")
	}
	var bound struct {
		DeviceNumber string `json:"device_number"`
		Voucher      string `json:"voucher"`
	}
	if json.Unmarshal(raw, &bound) != nil || bound.DeviceNumber != device {
		return errors.New("unbound or mismatched device")
	}
	var cred struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if json.Unmarshal([]byte(bound.Voucher), &cred) != nil || cred.Username == "" {
		return errors.New("device MQTT credentials unavailable")
	}
	o := mqtt.NewClientOptions().AddBroker(c.info.MQTTBroker).SetClientID(connectorID + "-" + device).SetUsername(cred.Username).SetPassword(cred.Password).SetAutoReconnect(false).SetConnectTimeout(5 * time.Second)
	client := mqtt.NewClient(o)
	defer client.Disconnect(100)
	tok := client.Connect()
	if !tok.WaitTimeout(6*time.Second) || tok.Error() != nil {
		return errors.New("MQTT connection failed")
	}
	b, e := json.Marshal(data)
	if e != nil {
		return e
	}
	tok = client.Publish("devices/telemetry", 1, false, b)
	if !tok.WaitTimeout(6*time.Second) || tok.Error() != nil {
		return errors.New("MQTT publish failed")
	}
	return nil
}
func (c *tracker) serve(ctx context.Context, ln net.Listener) error {
	defer ln.Close()
	done := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer done()
	slots := make(chan struct{}, 128)
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		conn, e := ln.Accept()
		if e != nil {
			if ctx.Err() != nil {
				return nil
			}
			return e
		}
		select {
		case slots <- struct{}{}:
		default:
			_ = conn.Close()
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			defer conn.Close()
			cancel := context.AfterFunc(ctx, func() { _ = conn.Close() })
			defer cancel()
			serveSession(ctx, conn, c, c)
		}()
	}
}
func main() {
	info := sdk.FromEnv()
	if info.ServiceIdentifier != connectorID || info.InstanceID == "" || info.BackendURL == "" || info.RuntimeToken == "" || info.MQTTBroker == "" {
		slog.Error("managed runtime configuration required")
		os.Exit(1)
	}
	allow, e := parseAllow(os.Getenv("TRACKER_ALLOWLIST_JSON"))
	if e != nil {
		slog.Error(e.Error())
		os.Exit(1)
	}
	addr := strings.TrimSpace(os.Getenv("TCP_LISTEN_ADDR"))
	if addr == "" {
		addr = "127.0.0.1:9002"
	}
	if _, _, e := net.SplitHostPort(addr); e != nil {
		slog.Error("invalid listener address")
		os.Exit(1)
	}
	if h, _, _ := net.SplitHostPort(addr); h != "127.0.0.1" && h != "::1" && os.Getenv("TRACKER_PRIVATE_NETWORK_APPROVED") != "yes" {
		slog.Error("explicit private network approval required for non-loopback listener")
		os.Exit(1)
	}
	ln, e := net.Listen("tcp", addr)
	if e != nil {
		slog.Error("tracker listener could not bind")
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	c := &tracker{info: info, platform: sdk.NewPlatformClient(info, nil), allow: allow, sessions: map[string]bool{}}
	go func() {
		if e := c.serve(ctx, ln); e != nil {
			slog.Error("tracker TCP service failed")
			stop()
		}
	}()
	if e := sdk.NewServer(info, c).Run(ctx); e != nil {
		slog.Error("SDK server failed")
		os.Exit(1)
	}
}
func fresh(ts time.Time) bool {
	age := time.Since(ts)
	return age >= -5*time.Minute && age <= 2*time.Hour
}
func sortedIDs(m map[string]string) []string {
	v := make([]string, 0, len(m))
	for k := range m {
		v = append(v, k)
	}
	sort.Strings(v)
	return v
}
func fixtureTime(ts time.Time) string { return ts.UTC().Format(time.RFC3339Nano) }
func bounds(lat, lon float64) bool    { return lat >= -90 && lat <= 90 && lon >= -180 && lon <= 180 }
func fail(s string) error             { return fmt.Errorf("%s", s) }
