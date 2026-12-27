package main

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"time"
)

const connectorID = "teltonika"

func crc16(b []byte) uint16 {
	var v uint16
	for _, x := range b {
		v ^= uint16(x)
		for j := 0; j < 8; j++ {
			if v&1 != 0 {
				v = (v >> 1) ^ 0xa001
			} else {
				v >>= 1
			}
		}
	}
	return v
}

type reader struct {
	b []byte
	i int
}

func (r *reader) take(n int) ([]byte, error) {
	if n < 0 || n > len(r.b)-r.i {
		return nil, fail("truncated AVL")
	}
	b := r.b[r.i : r.i+n]
	r.i += n
	return b, nil
}
func (r *reader) n(sz int) (int, error) {
	b, e := r.take(sz)
	if e != nil {
		return 0, e
	}
	if sz == 1 {
		return int(b[0]), nil
	}
	return int(binary.BigEndian.Uint16(b)), nil
}

type avlRecord struct {
	stamp  time.Time
	values map[string]any
}

func parseAVL(data []byte) ([]avlRecord, error) {
	if len(data) < 3 {
		return nil, fail("short AVL data")
	}
	codec := data[0]
	if codec != 8 && codec != 0x8e {
		return nil, fail("unsupported codec")
	}
	count := int(data[1])
	if count < 1 || count > 127 {
		return nil, fail("invalid record count")
	}
	r := reader{b: data, i: 2}
	width := 1
	if codec == 0x8e {
		width = 2
	}
	out := make([]avlRecord, 0, count)
	for k := 0; k < count; k++ {
		hdr, e := r.take(24)
		if e != nil {
			return nil, e
		}
		ms := binary.BigEndian.Uint64(hdr[0:8])
		if ms > 4102444800000 {
			return nil, fail("AVL timestamp outside scope")
		}
		ts := time.UnixMilli(int64(ms))
		lon := float64(int32(binary.BigEndian.Uint32(hdr[9:13]))) / 1e7
		lat := float64(int32(binary.BigEndian.Uint32(hdr[13:17]))) / 1e7
		alt := int16(binary.BigEndian.Uint16(hdr[17:19]))
		course := int(binary.BigEndian.Uint16(hdr[19:21]))
		sat := int(hdr[21])
		speed := int(binary.BigEndian.Uint16(hdr[22:24]))
		if !bounds(lat, lon) || course > 360 || hdr[8] > 2 {
			return nil, fail("invalid AVL GPS fields")
		}
		if _, e = r.take(width); e != nil {
			return nil, e
		}
		total, e := r.n(width)
		if e != nil || total > 4096 {
			return nil, fail("invalid I/O count")
		}
		seen := 0
		// Parse lengths and count but intentionally discard IO payloads: IDs are model-specific.
		for _, size := range []int{1, 2, 4, 8} {
			n, e := r.n(width)
			if e != nil || n > total-seen {
				return nil, fail("AVL fixed I/O count mismatch")
			}
			if _, e = r.take(n * (width + size)); e != nil {
				return nil, e
			}
			seen += n
		}
		if codec == 0x8e {
			n, e := r.n(2)
			if e != nil || n > total-seen {
				return nil, fail("AVL variable I/O count mismatch")
			}
			for j := 0; j < n; j++ {
				if _, e = r.take(2); e != nil {
					return nil, e
				}
				l, e := r.n(2)
				if e != nil {
					return nil, e
				}
				if _, e = r.take(l); e != nil {
					return nil, e
				}
			}
			seen += n
		}
		if seen != total {
			return nil, fail("AVL total I/O mismatch")
		}
		m := map[string]any{"satellites": sat, "position_valid": false, "fix_time": fixtureTime(ts), "observed_at": fixtureTime(time.Now())}
		if sat > 0 && fresh(ts) {
			m["position_valid"] = true
			m["latitude"] = lat
			m["longitude"] = lon
			m["altitude_m"] = alt
			m["course_deg"] = course
			m["speed_kmh"] = speed
		}
		out = append(out, avlRecord{stamp: ts, values: m})
	}
	if r.i != len(data)-1 || int(data[r.i]) != count {
		return nil, fail("second AVL record count mismatch or trailing bytes")
	}
	return out, nil
}
func packet(r io.Reader) ([]avlRecord, error) {
	var h [8]byte
	if _, e := io.ReadFull(r, h[:]); e != nil {
		return nil, e
	}
	n := binary.BigEndian.Uint32(h[4:])
	if binary.BigEndian.Uint32(h[:4]) != 0 || n < 3 || n > 65536 {
		return nil, fail("AVL preamble or length")
	}
	p := make([]byte, int(n)+4)
	if _, e := io.ReadFull(r, p); e != nil {
		return nil, e
	}
	if binary.BigEndian.Uint32(p[n:]) != uint32(crc16(p[:n])) {
		return nil, fail("AVL CRC mismatch")
	}
	return parseAVL(p[:n])
}
func readID(r io.Reader) (string, error) {
	var h [2]byte
	if _, e := io.ReadFull(r, h[:]); e != nil {
		return "", e
	}
	if binary.BigEndian.Uint16(h[:]) != 15 {
		return "", fail("IMEI length")
	}
	v := make([]byte, 15)
	if _, e := io.ReadFull(r, v); e != nil {
		return "", e
	}
	if !digits.Match(v) {
		return "", fail("invalid IMEI")
	}
	return string(v), nil
}
func serveSession(ctx context.Context, c net.Conn, t *tracker, p publisher) error {
	_ = c.SetDeadline(time.Now().Add(15 * time.Second))
	id, e := readID(c)
	if e != nil {
		return e
	}
	n, release, ok := t.claim(id)
	if !ok {
		_, _ = c.Write([]byte{0})
		return fail("tracker unauthorized or duplicate")
	}
	defer release()
	if _, e = c.Write([]byte{1}); e != nil {
		return e
	}
	var last time.Time
	for ctx.Err() == nil {
		_ = c.SetDeadline(time.Now().Add(2 * time.Minute))
		records, e := packet(c)
		if e != nil {
			return e
		}
		for _, r := range records {
			if !fresh(r.stamp) || !r.stamp.After(last) {
				continue
			}
			if e = p.Publish(ctx, n, r.values); e != nil {
				return e
			}
			last = r.stamp
		}
		a := binary.BigEndian.AppendUint32(nil, uint32(len(records)))
		if _, e = c.Write(a); e != nil {
			return e
		}
	}
	return ctx.Err()
}
