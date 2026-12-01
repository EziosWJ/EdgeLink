package transport

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"sync/atomic"
	"time"

	"go.bug.st/serial"
)

// SerialConn wraps a serial port used for RTU communication.
type SerialConn struct {
	device string
	mode   serial.Mode
	port   serial.Port
	// A timed-out native write retires the port until its worker closes it.
	retiring <-chan struct{}
}

func NewSerial(device string, mode serial.Mode) *SerialConn {
	return &SerialConn{device: device, mode: mode}
}

func (c *SerialConn) Open(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.IsOpen() {
		return nil
	}
	if c.retiring != nil {
		select {
		case <-c.retiring:
			c.retiring = nil
		default:
			return errors.New("transport: previous serial write is still closing")
		}
	}
	port, err := serial.Open(c.device, &c.mode)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		_ = port.Close()
		return err
	}
	c.port = port
	return nil
}

func (c *SerialConn) Close() error {
	if !c.IsOpen() {
		return nil
	}
	port := c.port
	c.port = nil
	return port.Close()
}

func (c *SerialConn) IsOpen() bool { return c.port != nil }
func (c *SerialConn) Mode() Mode   { return ModeRTU }

func (c *SerialConn) FlushInput() error {
	if !c.IsOpen() {
		return net.ErrClosed
	}
	return c.port.ResetInputBuffer()
}

func (c *SerialConn) Write(ctx context.Context, frame []byte, timeout time.Duration) error {
	_, err := c.WriteFrame(ctx, frame, timeout)
	return err
}

func (c *SerialConn) WriteFrame(ctx context.Context, frame []byte, timeout time.Duration) (bool, error) {
	if !c.IsOpen() {
		return false, net.ErrClosed
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	port, data := c.port, bytes.Clone(frame)
	type writeResult struct {
		sent bool
		err  error
	}
	done := make(chan writeResult, 1)
	// The writer and timeout path compete to claim the native write.
	var claimed atomic.Bool
	retire := make(chan bool, 1)
	closed := make(chan struct{})
	go func() {
		var result writeResult
		if claimed.CompareAndSwap(false, true) {
			result.sent, result.err = writeAll(ctx, port, data)
		}
		done <- result
		if <-retire {
			_ = port.Close()
			close(closed)
		}
	}()
	select {
	case result := <-done:
		retire <- false
		if ctx.Err() != nil {
			return result.sent, ctx.Err()
		}
		return result.sent, result.err
	case <-ctx.Done():
		// If the native write already started, its byte count may be
		// unavailable until after this call returns.
		mayHaveSent := !claimed.CompareAndSwap(false, true)
		select {
		case result := <-done:
			mayHaveSent = result.sent
		default:
		}
		retire <- true
		c.port = nil
		c.retiring = closed
		return mayHaveSent, ctx.Err()
	}
}

func (c *SerialConn) Read(buf []byte, deadline time.Time) (int, error) {
	if !c.IsOpen() {
		return 0, net.ErrClosed
	}
	timeout := serial.NoTimeout
	if !deadline.IsZero() {
		timeout = time.Until(deadline)
		if timeout <= 0 {
			return 0, os.ErrDeadlineExceeded
		}
	}
	if err := c.port.SetReadTimeout(timeout); err != nil {
		return 0, err
	}
	n, err := c.port.Read(buf)
	if n == 0 && err == nil && len(buf) != 0 {
		err = os.ErrDeadlineExceeded
	}
	return n, err
}
