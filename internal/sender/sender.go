// Package sender implements the Zabbix trapper client protocol ("sender data")
// without zabbix_sender.
//
// Frame: "ZBXD" | flags(1) | len(4 LE) | reserved(4 LE) | JSON.
// Flags: 0x01 = Zabbix protocol, 0x02 = zlib, 0x04 = large packet (8-byte lengths).
package sender

import (
	"bytes"
	"compress/zlib"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"strconv"
	"time"
)

const maxResponse = 16 << 20

var infoRegex = regexp.MustCompile(`(?i)processed:?\s*(\d+);?\s*failed:?\s*(\d+);?\s*total:?\s*(\d+);?\s*seconds spent:?\s*([\d.]+)`)

type Result struct {
	Processed int
	Failed    int
	Total     int
	Spent     float64 // Processing time reported by the server, in seconds.
}

// Client opens a connection per packet because the trapper closes it after responding.
type Client struct {
	Addr     string
	Timeout  time.Duration
	Compress bool
}

func (c *Client) Send(ctx context.Context, payload []byte) (Result, error) {
	d := net.Dialer{Timeout: c.Timeout}
	conn, err := d.DialContext(ctx, "tcp", c.Addr)
	if err != nil {
		return Result{}, fmt.Errorf("connect: %w", err)
	}
	defer conn.Close()
	if c.Timeout > 0 {
		conn.SetDeadline(time.Now().Add(c.Timeout))
	}

	if _, err := conn.Write(Packet(payload, c.Compress)); err != nil {
		return Result{}, fmt.Errorf("write: %w", err)
	}
	body, err := readFrame(conn)
	if err != nil {
		return Result{}, err
	}
	return ParseResponse(body)
}

func Packet(payload []byte, compress bool) []byte {
	flags := byte(0x01)
	reserved := uint32(0)
	body := payload
	if compress {
		var buf bytes.Buffer
		w := zlib.NewWriter(&buf)
		w.Write(payload)
		w.Close()
		flags |= 0x02
		reserved = uint32(len(payload))
		body = buf.Bytes()
	}
	out := make([]byte, 13, 13+len(body))
	copy(out, "ZBXD")
	out[4] = flags
	binary.LittleEndian.PutUint32(out[5:], uint32(len(body)))
	binary.LittleEndian.PutUint32(out[9:], reserved)
	return append(out, body...)
}

func readFrame(r io.Reader) ([]byte, error) {
	hdr := make([]byte, 5)
	if _, err := io.ReadFull(r, hdr); err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}
	if string(hdr[:4]) != "ZBXD" {
		return nil, fmt.Errorf("invalid header %q", hdr[:4])
	}
	flags := hdr[4]
	var dataLen, reserved uint64
	if flags&0x04 != 0 {
		ext := make([]byte, 16)
		if _, err := io.ReadFull(r, ext); err != nil {
			return nil, fmt.Errorf("read header: %w", err)
		}
		dataLen, reserved = binary.LittleEndian.Uint64(ext[:8]), binary.LittleEndian.Uint64(ext[8:])
	} else {
		ext := make([]byte, 8)
		if _, err := io.ReadFull(r, ext); err != nil {
			return nil, fmt.Errorf("read header: %w", err)
		}
		dataLen, reserved = uint64(binary.LittleEndian.Uint32(ext[:4])), uint64(binary.LittleEndian.Uint32(ext[4:]))
	}
	if dataLen > maxResponse {
		return nil, fmt.Errorf("response too large: %d", dataLen)
	}
	data := make([]byte, dataLen)
	if _, err := io.ReadFull(r, data); err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}
	if flags&0x02 == 0 {
		return data, nil
	}
	zr, err := zlib.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("zlib: %w", err)
	}
	defer zr.Close()
	out, err := io.ReadAll(io.LimitReader(zr, maxResponse))
	if err != nil {
		return nil, fmt.Errorf("decompress: %w", err)
	}
	if uint64(len(out)) != reserved {
		return nil, errors.New("decompressed size mismatch")
	}
	return out, nil
}

// ParseResponse parses {"response":"success","info":"processed: N; failed: M; total: T; seconds spent: S"}.
func ParseResponse(body []byte) (Result, error) {
	var raw struct {
		Response string `json:"response"`
		Info     string `json:"info"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return Result{}, fmt.Errorf("bad response json: %w", err)
	}
	if raw.Response != "success" {
		return Result{}, fmt.Errorf("server said %q: %s", raw.Response, raw.Info)
	}
	m := infoRegex.FindStringSubmatch(raw.Info)
	if m == nil {
		return Result{}, fmt.Errorf("unparsable info %q", raw.Info)
	}
	var r Result
	r.Processed, _ = strconv.Atoi(m[1])
	r.Failed, _ = strconv.Atoi(m[2])
	r.Total, _ = strconv.Atoi(m[3])
	r.Spent, _ = strconv.ParseFloat(m[4], 64)
	return r, nil
}
