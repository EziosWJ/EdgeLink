package transport

import (
	"context"
	"fmt"
	"net"
	"time"
)

// TCPConn carries either MBAP or RTU frames over a TCP stream.
type TCPConn struct {
	address string
	mode    Mode
	dialer  net.Dialer
	conn    *net.TCPConn
}

func NewTCP(address string, mode Mode, connectTimeout time.Duration) *TCPConn {
	return &TCPConn{address: address, mode: mode, dialer: net.Dialer{Timeout: connectTimeout}}
}

func (c *TCPConn) Open(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.IsOpen() {
		return nil
	}
	if c.mode != ModeTCP && c.mode != ModeRTUOverTCP {
		return fmt.Errorf("transport: unsupported TCP mode %q", c.mode)
	}
	conn, err := c.dialer.DialContext(ctx, "tcp", c.address)
	if err != nil {
		return err
	}
	c.conn = conn.(*net.TCPConn)
	return nil
}

func (c *TCPConn) Close() error {
	if !c.IsOpen() {
		return nil
	}
	conn := c.conn
	c.conn = nil
	return conn.Close()
}

func (c *TCPConn) IsOpen() bool { return c.conn != nil }
func (c *TCPConn) Mode() Mode   { return c.mode }

func (c *TCPConn) FlushInput() error {
	if !c.IsOpen() {
		return net.ErrClosed
	}
	return drainSocket(c.conn, true)
}

func (c *TCPConn) Write(ctx context.Context, frame []byte, timeout time.Duration) error {
	_, err := c.WriteFrame(ctx, frame, timeout)
	return err
}

func (c *TCPConn) WriteFrame(ctx context.Context, frame []byte, timeout time.Duration) (bool, error) {
	if !c.IsOpen() {
		return false, net.ErrClosed
	}
	return writeNetwork(ctx, c.conn, timeout, func(ctx context.Context) (bool, error) { return writeAll(ctx, c.conn, frame) })
}

func (c *TCPConn) Read(buf []byte, deadline time.Time) (int, error) {
	if !c.IsOpen() {
		return 0, net.ErrClosed
	}
	if err := c.conn.SetReadDeadline(deadline); err != nil {
		return 0, err
	}
	return c.conn.Read(buf)
}
