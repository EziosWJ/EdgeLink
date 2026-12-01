package modbus

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/transport"
)

type TransactionStatus string

const (
	StatusOK        TransactionStatus = "ok"
	StatusTimeout   TransactionStatus = "timeout"
	StatusCRCError  TransactionStatus = "crc_err"
	StatusException TransactionStatus = "exception"
	StatusIOError   TransactionStatus = "io_err"
)

// Status classifies the transaction for diagnostics. Slave exceptions retain the
// codec's response with ExceptionCode set and a nil Err.
func (r TransactionResult) Status() TransactionStatus {
	switch {
	case isTimeout(r.Err):
		return StatusTimeout
	case errors.Is(r.Err, ErrCRC):
		return StatusCRCError
	case r.Err != nil:
		return StatusIOError
	case r.Response.ExceptionCode != 0:
		return StatusException
	default:
		return StatusOK
	}
}

// Executor owns the transaction sequence for one connection. The channel worker
// opens the connection and serializes calls to Execute.
type Executor struct {
	conn     transport.Conn
	nextTxID uint16
}

func NewExecutor(conn transport.Conn) *Executor { return &Executor{conn: conn} }

// Execute sends one request without retries. Timeout covers the complete exchange,
// including the write. A shorter context deadline takes precedence.
func (e *Executor) Execute(ctx context.Context, req Request, timeout time.Duration) (result TransactionResult) {
	started := time.Now()
	defer func() { result.Duration = time.Since(started) }()
	ctx, cancel := context.WithDeadline(ctx, started.Add(timeout))
	defer cancel()
	deadline, _ := ctx.Deadline()

	if result.Err = ctx.Err(); result.Err != nil {
		return result
	}
	mode := e.conn.Mode()
	txID := e.nextTxID
	switch mode {
	case transport.ModeTCP:
		result.RawTX, result.Err = EncodeMBAP(req, txID)
	case transport.ModeRTU, transport.ModeRTUOverTCP, transport.ModeRTUOverUDP:
		result.RawTX, result.Err = EncodeRTU(req)
	default:
		result.Err = fmt.Errorf("modbus: unsupported transport mode %q", mode)
	}
	if result.Err != nil {
		return result
	}

	streamSocket := mode == transport.ModeTCP || mode == transport.ModeRTUOverTCP
	if result.Err = e.conn.FlushInput(); result.Err != nil {
		if streamSocket {
			_ = e.conn.Close()
		}
		return result
	}
	if result.Err = ctx.Err(); result.Err != nil {
		return result
	}
	if mode == transport.ModeTCP {
		e.nextTxID++
	}
	if result.MayHaveSent, result.Err = transport.WriteFrame(ctx, e.conn, result.RawTX, time.Until(deadline)); result.Err != nil {
		// A failed send may have left a partial request in the TCP stream.
		if streamSocket {
			_ = e.conn.Close()
		}
		return result
	}

	switch mode {
	case transport.ModeTCP:
		result.Response, result.RawRX, result.Err = e.readMBAP(ctx, req, txID)
	case transport.ModeRTUOverUDP:
		result.Response, result.RawRX, result.Err = e.readRTUDatagram(ctx, req)
	default:
		result.Response, result.RawRX, result.Err = e.readRTUStream(ctx, req)
	}
	return result
}

func (e *Executor) readMBAP(ctx context.Context, req Request, txID uint16) (Response, []byte, error) {
	var buf [mbapPrefixSize + maxMBAPLength]byte
	n, err := e.readFull(ctx, buf[:mbapPrefixSize])
	if err != nil {
		if n > 0 || (!isTimeout(err) && !errors.Is(err, context.Canceled)) {
			_ = e.conn.Close()
		}
		return Response{}, buf[:n], err
	}
	length := int(binary.BigEndian.Uint16(buf[4:6]))
	if binary.BigEndian.Uint16(buf[2:4]) != 0 || length < 2 || length > maxMBAPLength {
		_ = e.conn.Close()
		_, err := DecodeMBAP(buf[:mbapPrefixSize], req, txID)
		return Response{}, buf[:mbapPrefixSize], err
	}
	n, err = e.readFull(ctx, buf[mbapPrefixSize:mbapPrefixSize+length])
	frame := buf[:mbapPrefixSize+n]
	if err != nil {
		_ = e.conn.Close()
		return Response{}, frame, err
	}
	response, err := DecodeMBAP(frame, req, txID)
	return response, frame, err
}

func (e *Executor) readRTUDatagram(ctx context.Context, req Request) (Response, []byte, error) {
	var buf [rtuOverhead + maxPDUSize]byte
	var rejected []byte
	var rejectedErr error
	for {
		n, err := e.read(ctx, buf[:])
		frame := buf[:n]
		if err != nil && !errors.Is(err, io.ErrShortBuffer) {
			if isTimeout(err) && rejectedErr != nil {
				return Response{}, rejected, rejectedErr
			}
			return Response{}, rejected, err
		}
		if len(frame) >= 2 && !matchesRTU(frame, req) {
			continue
		}
		if err == nil {
			var response Response
			response, err = DecodeRTU(frame, req)
			if err == nil {
				return response, frame, nil
			}
		}
		rejected, rejectedErr = bytes.Clone(frame), err
	}
}

func (e *Executor) readRTUStream(ctx context.Context, req Request) (Response, []byte, error) {
	// Keep enough room to validate even a malformed byte-count declaration.
	const maxWireSize = 5 + 255
	var buf [maxWireSize]byte
	pending := buf[:0]
	var rejected []byte
	var rejectedErr, readErr error
	for {
		need := 1
		if len(pending) < 2 {
			need = 2 - len(pending)
		}
		consumed := 0
		if errors.Is(readErr, context.Canceled) {
			return Response{}, bytes.Clone(pending), readErr
		}
	scan:
		for offset := 0; offset+1 < len(pending); offset++ {
			candidate := pending[offset:]
			size := rtuResponseSize(candidate)
			matches := matchesRTU(candidate, req)
			switch {
			case size < 0:
				continue
			case size == 0 || size > len(candidate):
				// A plausible matching header takes precedence over anything
				// that might look like a frame inside its payload.
				if matches && expectedRTUSize(req, candidate, size) {
					consumed = offset
					if size > 0 {
						need = size - len(candidate)
					}
					break scan
				}
			default:
				frame := candidate[:size]
				payloadEnd := size - 2
				if CRC16(frame[:payloadEnd]) != binary.LittleEndian.Uint16(frame[payloadEnd:]) {
					if matches {
						rejected, rejectedErr = bytes.Clone(frame), ErrCRC
					}
					continue
				}
				if matches {
					response, err := DecodeRTU(frame, req)
					if err == nil {
						return response, bytes.Clone(frame), nil
					}
					rejected, rejectedErr = bytes.Clone(frame), err
				}
				// CRC-qualified frames from another exchange can be discarded whole.
				consumed = offset + size
				break scan
			}
		}
		if readErr != nil {
			if isTimeout(readErr) && rejectedErr != nil {
				return Response{}, rejected, rejectedErr
			}
			if e.conn.Mode() == transport.ModeRTUOverTCP && !isTimeout(readErr) && !errors.Is(readErr, context.Canceled) {
				_ = e.conn.Close()
			}
			return Response{}, bytes.Clone(pending), readErr
		}
		if consumed == 0 && len(pending) == maxWireSize {
			consumed = 1
		}
		if consumed > 0 {
			pending = pending[:copy(buf[:], pending[consumed:])]
			if need == 1 && len(pending) > 0 {
				// A complete frame was skipped. Inspect bytes already buffered.
				continue
			}
		}
		n, err := e.read(ctx, buf[len(pending):len(pending)+need])
		pending = buf[:len(pending)+n]
		readErr = err
		if n == 0 && err == nil {
			readErr = io.ErrNoProgress
		}
	}
}

func matchesRTU(frame []byte, req Request) bool {
	fc := FunctionCode(frame[1])
	return frame[0] == req.SlaveID && (fc == req.Function || fc == req.Function|exceptionFlag)
}

// rtuResponseSize returns zero when a byte count is still needed, and -1
// when the header cannot start a supported response.
func rtuResponseSize(frame []byte) int {
	if frame[0] < 1 || frame[0] > 247 {
		return -1
	}
	fc := FunctionCode(frame[1])
	var size int
	switch fc &^ exceptionFlag {
	case FCReadCoils, FCReadDiscreteInputs, FCReadHoldingRegisters, FCReadInputRegisters:
		if fc&exceptionFlag == 0 {
			if len(frame) < 3 {
				return 0
			}
			size = 5 + int(frame[2])
		}
	case FCWriteSingleCoil, FCWriteSingleRegister, FCWriteMultipleCoils, FCWriteMultipleRegisters:
		size = 8
	default:
		return -1
	}
	if fc&exceptionFlag != 0 {
		return 5
	}
	return size
}

func expectedRTUSize(req Request, frame []byte, size int) bool {
	if size == 0 || FunctionCode(frame[1])&exceptionFlag != 0 {
		return true
	}
	switch req.Function {
	case FCReadCoils, FCReadDiscreteInputs:
		return size == 5+packedBitBytes(req.Quantity)
	case FCReadHoldingRegisters, FCReadInputRegisters:
		return size == 5+2*int(req.Quantity)
	default:
		return true
	}
}

func (e *Executor) readFull(ctx context.Context, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := e.read(ctx, buf[total:])
		total += n
		if err != nil && (total < len(buf) || ctx.Err() != nil) {
			return total, err
		}
		if n == 0 {
			return total, io.ErrNoProgress
		}
	}
	return total, nil
}

// Conn has an absolute read deadline. Short reads of the deadline window also
// let the channel worker observe cancellation without a concurrent Conn call.
func (e *Executor) read(ctx context.Context, buf []byte) (int, error) {
	deadline, _ := ctx.Deadline()
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		step := time.Now().Add(20 * time.Millisecond)
		readDeadline := deadline
		if step.Before(readDeadline) {
			readDeadline = step
		}
		n, err := e.conn.Read(buf, readDeadline)
		if ctx.Err() != nil {
			return n, ctx.Err()
		}
		if n > 0 || !isTimeout(err) || readDeadline.Equal(deadline) {
			return n, err
		}
	}
}

func isTimeout(err error) bool {
	var timeout interface{ Timeout() bool }
	return errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) ||
		(errors.As(err, &timeout) && timeout.Timeout())
}
