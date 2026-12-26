package devicesim

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/modbus"
)

type Frame struct {
	Transport string `json:"transport"`
	Unit      byte   `json:"unit"`
	Millis    int64  `json:"relative_ms"`
	TX        string `json:"tx"`
	RX        string `json:"rx"`
}
type Options struct {
	Transport string
	Replay    []Frame
	Fault     string
	At        int
}

func exchange(ctx context.Context, pair link, m *model, o Options, i int, req modbus.Request, f *Frame) (modbus.Response, error) {
	var empty modbus.Response
	var tx, rx []byte
	var err error
	id := uint16(i + 1)
	if o.Transport == "tcp" {
		tx, err = modbus.EncodeMBAP(req, id)
	} else {
		tx, err = modbus.EncodeRTU(req)
	}
	if err != nil {
		return empty, err
	}
	*f = Frame{Transport: o.Transport, Unit: req.SlaveID, Millis: int64(i) * 10, TX: hex.EncodeToString(tx)}
	if o.Replay != nil {
		if i >= len(o.Replay) {
			return empty, fmt.Errorf("missing replay request")
		}
		saved := o.Replay[i]
		if saved.Unit != f.Unit || saved.Transport != o.Transport || saved.TX != f.TX || saved.Millis < 0 || (i > 0 && saved.Millis < o.Replay[i-1].Millis) {
			return empty, fmt.Errorf("unexpected request %s, recording %s", f.TX, saved.TX)
		}
		f.Millis = saved.Millis
		if saved.RX == "" {
			return empty, fmt.Errorf("missing replay response")
		}
		rx, err = hex.DecodeString(saved.RX)
		if err != nil {
			return empty, err
		}
	} else {
		if err = transfer(ctx, pair.client, pair.server, tx); err != nil {
			return empty, err
		}
		fault := ""
		if i+1 == o.At {
			fault = o.Fault
		}
		switch fault {
		case "disconnect":
			pair.server.Close()
			return empty, fmt.Errorf("disconnected")
		case "timeout":
			select {
			case <-ctx.Done():
				return empty, fmt.Errorf("%s: %w", fault, ctx.Err())
			case <-time.After(50 * time.Millisecond):
				return empty, fmt.Errorf("%s: response deadline exceeded", fault)
			}
		case "duplicate", "overwrite":
			if _, err = m.call(value(m.l, map[string]any{"action": fault})); err != nil {
				return empty, err
			}
		case "", "exception", "corrupt", "late":
		default:
			return empty, fmt.Errorf("unknown fault %q", fault)
		}
		result, err := m.response(req, fault)
		if err != nil {
			return empty, err
		}
		pdu, err := modbus.EncodeResponsePDU(result, req)
		if err != nil {
			return empty, err
		}
		if o.Transport == "tcp" {
			rx = append([]byte{}, tx[:7]...)
			binary.BigEndian.PutUint16(rx[4:], uint16(len(pdu)+1))
			rx = append(rx, pdu...)
		} else {
			rx = append([]byte{req.SlaveID}, pdu...)
			rx = binary.LittleEndian.AppendUint16(rx, modbus.CRC16(rx))
		}
		if fault == "corrupt" {
			rx[0] ^= 1
		}
		if fault == "late" {
			// A response arriving after the receiver deadline is retained as evidence
			// but is never offered to the next request.
			if err = pair.client.SetDeadline(time.Now().Add(5 * time.Millisecond)); err != nil {
				return empty, err
			}
			if n, e := pair.client.Read(make([]byte, 1)); n != 0 || !os.IsTimeout(e) {
				return empty, fmt.Errorf("unexpected early response: %v", e)
			}
			if err = transfer(ctx, pair.server, pair.client, rx); err != nil {
				return empty, err
			}
			f.RX = hex.EncodeToString(rx)
			return empty, fmt.Errorf("late response discarded")
		}
		if err = transfer(ctx, pair.server, pair.client, rx); err != nil {
			return empty, err
		}
	}
	f.RX = hex.EncodeToString(rx)
	if o.Transport == "tcp" {
		return modbus.DecodeMBAP(rx, req, id)
	}
	return modbus.DecodeRTU(rx, req)
}
