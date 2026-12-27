// Package slave implements the EdgeLink Modbus TCP server (slave).
//
// Reads are served from the point store without touching the field bus. Writes
// only apply to mappings with a control binding: they are submitted to the
// control engine, which acknowledges or rejects them asynchronously. The
// mapped status word exposes the eventual result to the Modbus master.
//
// Framing choices: only frames for the configured unit ID are answered; frames
// for other unit IDs are silently ignored so a shared TCP port remains usable.
// Malformed MBAP framing (nonzero protocol ID, invalid length, truncated body)
// closes the connection. Unsupported function codes receive exception 0x01.
// Reading an unmapped address within the 16-bit space returns zero.
package slave

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

const (
	maxMBAPBody        = 1 + 253 // Unit ID plus the largest PDU.
	statusPollInterval = 50 * time.Millisecond
	responseWriteLimit = 10 * time.Second
	maxStatusTrackers  = 128
)

// ErrClosed reports use of a server after Close.
var ErrClosed = errors.New("slave: server is closed")

// ControlEngine is the subset of control.Engine used by the Modbus slave.
type ControlEngine interface {
	Execute(ctx context.Context, req control.ExecuteRequest) (control.Execution, error)
	Get(id string) (control.Execution, bool, error)
}

// Options assembles a Modbus TCP slave server.
type Options struct {
	Bundle   *config.Bundle
	Store    *point.Store
	Controls ControlEngine
	Logger   *slog.Logger
}

// Server serves the configured unit's mapped address space over Modbus TCP.
type Server struct {
	monitor    Monitor
	unitID     uint8
	listenAddr string
	store      *point.Store
	controls   ControlEngine
	logger     *slog.Logger
	mapper     *mapper

	ctx    context.Context
	cancel context.CancelFunc

	closeOnce sync.Once
	mu        sync.Mutex
	listener  net.Listener
	closed    bool
	conns     map[net.Conn]struct{}

	handlers     sync.WaitGroup
	trackers     sync.WaitGroup
	trackerSlots chan struct{}
}

// NewServer validates the modbus_slave section, builds the read/write mapper
// and allocates implicit status registers. Start must be called to bind.
func NewServer(opts Options) (*Server, error) {
	if opts.Bundle == nil {
		return nil, errors.New("slave: config bundle is required")
	}
	settings := opts.Bundle.ModbusSlave
	if !settings.Enabled {
		return nil, errors.New("slave: modbus_slave is disabled")
	}
	if opts.Store == nil {
		return nil, errors.New("slave: point store is required")
	}
	if opts.Controls == nil {
		return nil, errors.New("slave: control engine is required")
	}
	if settings.UnitID < 1 || settings.UnitID > 247 {
		return nil, fmt.Errorf("slave: unit_id %d must be in 1..247", settings.UnitID)
	}
	if settings.ListenAddr == "" {
		return nil, errors.New("slave: listen_addr is required")
	}
	if settings.StatusBaseAddress != nil && (*settings.StatusBaseAddress < 0 || *settings.StatusBaseAddress >= addressSpace) {
		return nil, errors.New("slave: status_base_address must be in 0..65535")
	}
	mapped, err := newMapper(opts.Bundle, opts.Store)
	if err != nil {
		return nil, err
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Server{
		unitID: uint8(settings.UnitID), listenAddr: settings.ListenAddr,
		store: opts.Store, controls: opts.Controls, logger: logger, mapper: mapped,
		ctx: ctx, cancel: cancel, conns: make(map[net.Conn]struct{}),
		trackerSlots: make(chan struct{}, maxStatusTrackers),
	}, nil
}

// Start binds listen_addr and starts accepting connections. It returns after
// the bind succeeds; the accept loop and connection handlers run until the
// context is canceled or Close is called.
func (s *Server) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	if s.listener != nil {
		s.mu.Unlock()
		return errors.New("slave: server already started")
	}
	listener, err := net.Listen("tcp", s.listenAddr)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	s.listener = listener
	s.handlers.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.handlers.Done()
		s.acceptLoop(ctx, listener)
	}()
	context.AfterFunc(ctx, func() { _ = s.Close() })
	return nil
}

// Addr returns the bound TCP address, or nil before Start.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

// Close stops accepting, closes every connection, and waits for handlers and
// status pollers. It is idempotent and safe to call concurrently with Start
// and other Close calls.
func (s *Server) Close() error {
	s.closeOnce.Do(func() {
		s.cancel()
		s.mu.Lock()
		s.closed = true
		listener := s.listener
		open := make([]net.Conn, 0, len(s.conns))
		for conn := range s.conns {
			open = append(open, conn)
		}
		s.mu.Unlock()

		if listener != nil {
			_ = listener.Close()
		}
		for _, conn := range open {
			_ = conn.Close()
		}
		s.handlers.Wait()
		s.trackers.Wait()
	})
	return nil
}

func (s *Server) acceptLoop(ctx context.Context, listener net.Listener) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil || s.isClosed() {
				return
			}
			s.monitor.Record(false, "TCP accept failed", true)
			s.logger.Warn("modbus slave accept failed", "error", err)
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns[conn] = struct{}{}
		s.handlers.Add(1)
		s.mu.Unlock()
		go func() {
			defer s.handlers.Done()
			defer s.removeConn(conn)
			s.serveConn(ctx, conn)
		}()
	}
}

func (s *Server) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *Server) removeConn(conn net.Conn) {
	_ = conn.Close()
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
}

// serveConn processes MBAP frames sequentially. Frames addressed to another
// unit are silently ignored; malformed framing closes the connection.
func (s *Server) serveConn(ctx context.Context, conn net.Conn) {
	header := make([]byte, 6)
	for {
		if ctx.Err() != nil {
			return
		}
		if n, err := io.ReadFull(conn, header); err != nil {
			if n > 0 && !s.isClosed() {
				s.monitor.Record(false, "truncated MBAP header", false)
			}
			return
		}
		if binary.BigEndian.Uint16(header[2:4]) != 0 {
			s.monitor.Record(false, "invalid MBAP header", false)
			return
		}
		length := int(binary.BigEndian.Uint16(header[4:6]))
		if length < 2 || length > maxMBAPBody {
			s.monitor.Record(false, "invalid MBAP header", false)
			return
		}
		body := make([]byte, length)
		if _, err := io.ReadFull(conn, body); err != nil {
			if !s.isClosed() {
				s.monitor.Record(false, "truncated TCP request", false)
			}
			return
		}
		if body[0] != s.unitID {
			continue
		}
		pdu := s.respond(body[1:], false)
		if pdu == nil {
			continue
		}
		frame := make([]byte, 7+len(pdu))
		copy(frame[:2], header[:2])
		binary.BigEndian.PutUint16(frame[2:4], 0)
		binary.BigEndian.PutUint16(frame[4:6], uint16(1+len(pdu)))
		frame[6] = s.unitID
		copy(frame[7:], pdu)
		if err := conn.SetWriteDeadline(time.Now().Add(responseWriteLimit)); err != nil {
			return
		}
		if _, err := conn.Write(frame); err != nil {
			if !s.isClosed() {
				s.monitor.Record(false, "TCP response failed", false)
			}
			return
		}
	}
}

func (s *Server) handlePDU(pdu []byte) []byte {
	if len(pdu) == 0 {
		return nil
	}
	fc := modbus.FunctionCode(pdu[0])
	switch fc {
	case modbus.FCReadCoils, modbus.FCReadDiscreteInputs, modbus.FCReadHoldingRegisters, modbus.FCReadInputRegisters:
		req, err := modbus.DecodeRequestPDU(s.unitID, pdu)
		if err != nil {
			return modbus.EncodeExceptionPDU(fc, decodeExceptionCode(pdu))
		}
		data, err := s.mapper.read(req, s.store)
		if err != nil {
			s.logger.Warn("modbus slave read failed", "address", req.Address, "quantity", req.Quantity, "error", err)
			return modbus.EncodeExceptionPDU(fc, exceptionSlaveFailure)
		}
		response, err := modbus.EncodeResponsePDU(modbus.Response{
			SlaveID: req.SlaveID, Function: req.Function, Data: data,
		}, req)
		if err != nil {
			s.logger.Warn("modbus slave encode failed", "function", fc, "error", err)
			return modbus.EncodeExceptionPDU(fc, exceptionSlaveFailure)
		}
		return response
	case modbus.FCWriteSingleCoil, modbus.FCWriteSingleRegister, modbus.FCWriteMultipleCoils, modbus.FCWriteMultipleRegisters:
		req, err := modbus.DecodeRequestPDU(s.unitID, pdu)
		if err != nil {
			return modbus.EncodeExceptionPDU(fc, decodeExceptionCode(pdu))
		}
		response, code := s.executeWrite(req)
		if code != 0 {
			return modbus.EncodeExceptionPDU(fc, code)
		}
		encoded, err := modbus.EncodeResponsePDU(response, req)
		if err != nil {
			s.logger.Warn("modbus slave write echo failed", "function", fc, "error", err)
			return modbus.EncodeExceptionPDU(fc, exceptionSlaveFailure)
		}
		return encoded
	default:
		return modbus.EncodeExceptionPDU(fc, exceptionIllegalFunction)
	}
}

func decodeExceptionCode(pdu []byte) uint8 {
	if len(pdu) >= 5 {
		switch modbus.FunctionCode(pdu[0]) {
		case modbus.FCReadCoils, modbus.FCReadDiscreteInputs,
			modbus.FCReadHoldingRegisters, modbus.FCReadInputRegisters,
			modbus.FCWriteMultipleCoils, modbus.FCWriteMultipleRegisters:
			address := int(binary.BigEndian.Uint16(pdu[1:3]))
			quantity := int(binary.BigEndian.Uint16(pdu[3:5]))
			if address+quantity > addressSpace {
				return exceptionIllegalDataAddress
			}
		}
	}
	return exceptionIllegalDataValue
}

func (s *Server) executeWrite(req modbus.Request) (modbus.Response, uint8) {
	entry, code := s.mapper.writable(req)
	if code != 0 {
		return modbus.Response{}, code
	}
	param, err := decodeWriteParam(entry, req)
	if err != nil {
		return modbus.Response{}, exceptionIllegalDataValue
	}

	// s.ctx is canceled by Close and by Start's context, so admission cannot
	// outlive the server.
	execution, err := s.controls.Execute(s.ctx, control.ExecuteRequest{
		Source:            "modbus_slave",
		DeviceID:          entry.binding.deviceID,
		ControlTemplateID: entry.binding.controlTemplateID,
		Params:            map[string]any{entry.binding.paramName: param},
	})
	if err != nil {
		return modbus.Response{}, controlException(err)
	}

	if register := entry.binding.status; register != nil && execution.ExecID != "" {
		generation := register.begin()
		s.trackers.Add(1)
		go func() {
			defer s.trackers.Done()
			s.trackExecution(execution.ExecID, register, generation)
		}()
	}
	return modbus.Response{
		SlaveID: req.SlaveID, Function: req.Function, Data: writeEcho(req),
	}, 0
}

func controlException(err error) uint8 {
	switch {
	case errors.Is(err, control.ErrInvalidControl), errors.Is(err, control.ErrPrecondition):
		return exceptionIllegalDataValue
	case errors.Is(err, control.ErrControlBusy):
		return exceptionSlaveBusy
	case errors.Is(err, control.ErrDeviceUnavailable):
		return exceptionGatewayTarget
	default:
		return exceptionSlaveFailure
	}
}

func writeEcho(req modbus.Request) []byte {
	data := []byte{byte(req.Address >> 8), byte(req.Address)}
	switch req.Function {
	case modbus.FCWriteSingleCoil, modbus.FCWriteSingleRegister:
		return append(data, req.Data...)
	default:
		return append(data, byte(req.Quantity>>8), byte(req.Quantity))
	}
}

// trackExecution polls the control engine until the execution reaches a
// terminal state. Concurrent pollers are bounded by trackerSlots; the slot is
// acquired before polling starts and released by the deferred receive.
func (s *Server) trackExecution(execID string, register *statusRegister, generation uint64) {
	select {
	case s.trackerSlots <- struct{}{}:
	case <-s.ctx.Done():
		return
	}
	defer func() { <-s.trackerSlots }()

	ticker := time.NewTicker(statusPollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
		}
		execution, found, err := s.controls.Get(execID)
		if err != nil {
			continue
		}
		if !found {
			return
		}
		switch execution.Status {
		case control.StatusSucceeded:
			register.setIfCurrent(generation, statusSucceeded)
			return
		case control.StatusFailed, control.StatusRejected:
			register.setIfCurrent(generation, statusFailed)
			return
		case control.StatusUnknownTimeout:
			register.setIfCurrent(generation, statusUnknownTimeout)
			return
		}
	}
}
