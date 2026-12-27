package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

type sink struct{ ch chan map[string]any }

func (s sink) Publish(_ context.Context, n string, m map[string]any) error {
	if n != "asset-a" {
		return fail("wrong binding")
	}
	s.ch <- m
	return nil
}
func fixture(codec byte, ts time.Time) []byte {
	h := make([]byte, 24)
	binary.BigEndian.PutUint64(h[:8], uint64(ts.UnixMilli()))
	binary.BigEndian.PutUint32(h[9:13], uint32(40000000))
	lat := int32(-30000000)
	binary.BigEndian.PutUint32(h[13:17], uint32(lat))
	binary.BigEndian.PutUint16(h[17:19], 20)
	binary.BigEndian.PutUint16(h[19:21], 120)
	h[21] = 7
	binary.BigEndian.PutUint16(h[22:24], 90)
	d := append([]byte{codec, 1}, h...)
	if codec == 8 {
		d = append(d, 0, 1, 1, 42, 11, 0, 0, 0)
	} else {
		d = append(d, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 42, 0, 2, 0x11, 0x12)
	}
	return append(d, 1)
}
func framed(d []byte) []byte {
	b := binary.BigEndian.AppendUint32(nil, 0)
	b = binary.BigEndian.AppendUint32(b, uint32(len(d)))
	b = append(b, d...)
	return binary.BigEndian.AppendUint32(b, uint32(crc16(d)))
}
func TestWire(t *testing.T) {
	for _, c := range []byte{8, 0x8e} {
		p, e := packet(bytes.NewReader(framed(fixture(c, time.Now()))))
		if e != nil || len(p) != 1 {
			t.Fatal(c, p, e)
		}
		m := p[0].values
		if m["latitude"] != float64(-3) || m["longitude"] != float64(4) || m["speed_kmh"] != 90 || m["position_valid"] != true {
			t.Fatal(m)
		}
	}
	if crc16([]byte("123456789")) != 0xbb3d {
		t.Fatal("CRC16/IBM vector")
	}
}
func TestReject(t *testing.T) {
	b := framed(fixture(8, time.Now()))
	b[len(b)-1] ^= 1
	if _, e := packet(bytes.NewReader(b)); e == nil {
		t.Fatal("CRC failure accepted")
	}
	p := fixture(8, time.Now())
	p[len(p)-1] = 2
	if _, e := parseAVL(p); e == nil {
		t.Fatal("count mismatch accepted")
	}
	if _, e := parseAllow(`{"123456789012345":"a","123456789012346":"a"}`); e == nil {
		t.Fatal("duplicate allowed")
	}
}
func TestSession(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	_ = b.SetDeadline(time.Now().Add(2 * time.Second))
	s := sink{make(chan map[string]any, 1)}
	go serveSession(context.Background(), a, &tracker{allow: map[string]string{"123456789012345": "asset-a"}, sessions: map[string]bool{}}, s)
	if _, e := b.Write(append([]byte{0, 15}, []byte("123456789012345")...)); e != nil {
		t.Fatal(e)
	}
	v := make([]byte, 1)
	if _, e := io.ReadFull(b, v); e != nil || v[0] != 1 {
		t.Fatal(e)
	}
	if _, e := b.Write(framed(fixture(8, time.Now()))); e != nil {
		t.Fatal(e)
	}
	select {
	case <-s.ch:
	case <-time.After(time.Second):
		t.Fatal("missing telemetry")
	}
	ack := make([]byte, 4)
	if _, e := io.ReadFull(b, ack); e != nil || binary.BigEndian.Uint32(ack) != 1 {
		t.Fatal(e)
	}
}
func TestUnauthorized(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	_ = b.SetDeadline(time.Now().Add(time.Second))
	go func() {
		defer a.Close()
		_ = serveSession(context.Background(), a, &tracker{allow: map[string]string{}, sessions: map[string]bool{}}, sink{make(chan map[string]any, 1)})
	}()
	_, _ = b.Write(append([]byte{0, 15}, []byte("123456789012345")...))
	v := make([]byte, 1)
	if _, e := io.ReadFull(b, v); e != nil || v[0] != 0 {
		t.Fatal("unauthorized accepted")
	}
}
