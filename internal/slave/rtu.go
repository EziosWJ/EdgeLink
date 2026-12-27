package slave

import (
	"encoding/binary"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"go.bug.st/serial"
)

type Status struct {
	ID           string     `json:"id"`
	State        string     `json:"state"`
	Clients      *int       `json:"clients"`
	Requests     *uint64    `json:"requests"`
	Errors       *uint64    `json:"errors"`
	LastActivity *time.Time `json:"last_activity_at"`
	LastError    string     `json:"last_error"`
}
type Monitor struct {
	mu                 sync.Mutex
	status             Status
	requests, failures uint64
}

func (m *Monitor) Record(request bool, failure string, fatal bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := time.Now().UTC()
	m.status.LastActivity = &t
	if request {
		m.requests++
	}
	if failure != "" {
		m.failures++
		m.status.LastError = failure
	}
	if fatal {
		m.status.State = "error"
	}
}
func (m *Monitor) Snapshot(id string, clients *int) Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.status
	requests, failures := m.requests, m.failures
	s.Requests, s.Errors = &requests, &failures
	s.ID = id
	s.Clients = clients
	if s.State == "" {
		s.State = "listening"
	}
	return s
}
func (s *Server) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.conns)
	st := s.monitor.Snapshot("modbus_slave", &n)
	if s.closed || s.listener == nil {
		st.State = "disabled"
	}
	return st
}
func (s *Server) respond(pdu []byte, readonly bool) []byte {
	var out []byte
	if readonly && (pdu[0] < 1 || pdu[0] > 4) {
		out = []byte{pdu[0] | 128, 1}
	} else {
		out = s.handlePDU(pdu)
	}
	msg := ""
	if len(out) > 1 && out[0]&128 != 0 {
		msg = fmt.Sprintf("Modbus exception %02x", out[1])
	}
	s.monitor.Record(true, msg, false)
	return out
}

type RTU struct {
	server   *Server
	port     serial.Port
	done     chan struct{}
	once     sync.Once
	stop     chan struct{}
	maxPause time.Duration
}

func StartRTU(o Options) (*RTU, error) {
	c := o.Bundle.ModbusRTUSlave
	if c.BaudRate <= 0 || c.UnitID < 1 || c.UnitID > 247 {
		return nil, fmt.Errorf("invalid baud rate or unit")
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	mapper, err := newMapper(o.Bundle, o.Store)
	if err != nil {
		return nil, err
	}
	mode := serial.Mode{BaudRate: c.BaudRate, DataBits: c.DataBits, Parity: map[string]serial.Parity{"E": serial.EvenParity, "O": serial.OddParity, "N": serial.NoParity}[c.Parity]}
	if c.StopBits == 2 {
		mode.StopBits = serial.TwoStopBits
	}
	port, err := serial.Open(c.Port, &mode)
	if err != nil {
		return nil, err
	}
	bits := 1 + c.DataBits + c.StopBits
	if c.Parity != "N" {
		bits++
	}
	pause, gap := 750*time.Microsecond, 1750*time.Microsecond
	if c.BaudRate <= 19200 {
		pause = time.Second * time.Duration(15*bits) / time.Duration(10*c.BaudRate)
		gap = time.Second * time.Duration(35*bits) / time.Duration(10*c.BaudRate)
	}
	// Round up for serial backends with millisecond timeout resolution.
	if err = port.SetReadTimeout((gap + time.Millisecond - 1) / time.Millisecond * time.Millisecond); err != nil {
		port.Close()
		return nil, err
	}
	r := &RTU{maxPause: pause, server: &Server{unitID: uint8(c.UnitID), mapper: mapper, store: o.Store, logger: o.Logger}, port: port, stop: make(chan struct{}), done: make(chan struct{})}
	go r.run()
	return r, nil
}
func (r *RTU) Close() {
	r.once.Do(func() { close(r.stop); r.port.Close(); <-r.done })
}
func (r *RTU) Status() Status { return r.server.monitor.Snapshot("modbus_rtu_slave", nil) }
func (r *RTU) run() {
	defer close(r.done)
	var buf [256]byte
	frame := make([]byte, 0, 257)
	var last time.Time
	for {
		n, err := r.port.Read(buf[:])
		select {
		case <-r.stop:
			return
		default:
		}
		if err != nil {
			r.server.monitor.Record(false, "serial read failed", true)
			return
		}
		if n > 0 {
			now := time.Now()
			// Once a frame is interrupted or overflows, discard until bus silence.
			if len(frame) > 0 && now.Sub(last) > r.maxPause {
				frame = frame[:257]
			} else {
				frame = append(frame, buf[:min(n, 257-len(frame))]...)
			}
			last = now
			continue
		}
		if len(frame) == 0 {
			continue
		}
		f := frame
		frame = frame[:0]
		if len(f) < 4 || len(f) > 256 || binary.LittleEndian.Uint16(f[len(f)-2:]) != modbus.CRC16(f[:len(f)-2]) {
			r.server.monitor.Record(false, "invalid RTU frame or CRC", false)
			continue
		}
		if f[0] == 0 || f[0] != r.server.unitID {
			continue
		}
		out := append([]byte{f[0]}, r.server.respond(f[1:len(f)-2], true)...)
		out = binary.LittleEndian.AppendUint16(out, modbus.CRC16(out))
		if n, err := r.port.Write(out); err != nil || n != len(out) {
			r.server.monitor.Record(false, "serial write failed", true)
			return
		}
	}
}
