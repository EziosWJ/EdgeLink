package transport

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/netip"
	"time"

	"golang.org/x/sys/unix"
)

// UDPConn sends each frame in a single datagram to a configured remote peer.
type UDPConn struct {
	address      string
	strictSource bool
	remote       netip.AddrPort
	conn         *net.UDPConn
}

func NewUDP(address string, strictSource bool) *UDPConn {
	return &UDPConn{address: address, strictSource: strictSource}
}

func (c *UDPConn) Open(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.IsOpen() {
		return nil
	}
	host, service, err := net.SplitHostPort(c.address)
	if err != nil {
		return err
	}
	if host == "" {
		return fmt.Errorf("transport: UDP remote host is empty")
	}
	port, err := net.DefaultResolver.LookupPort(ctx, "udp", service)
	if err != nil {
		return err
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return err
		}
		ip = ips[0]
	}
	ip = ip.Unmap()
	network, local := "udp6", "[::]:0"
	if ip.Is4() {
		network, local = "udp4", "0.0.0.0:0"
	}
	conn, err := (&net.ListenConfig{}).ListenPacket(ctx, network, local)
	if err != nil {
		return err
	}
	c.remote = netip.AddrPortFrom(ip, uint16(port))
	c.conn = conn.(*net.UDPConn)
	return nil
}

func (c *UDPConn) Close() error {
	if !c.IsOpen() {
		return nil
	}
	conn := c.conn
	c.conn = nil
	return conn.Close()
}

func (c *UDPConn) IsOpen() bool { return c.conn != nil }
func (c *UDPConn) Mode() Mode   { return ModeRTUOverUDP }

func (c *UDPConn) FlushInput() error {
	if !c.IsOpen() {
		return net.ErrClosed
	}
	return drainSocket(c.conn, false)
}

func (c *UDPConn) Write(ctx context.Context, frame []byte, timeout time.Duration) error {
	_, err := c.WriteFrame(ctx, frame, timeout)
	return err
}

func (c *UDPConn) WriteFrame(ctx context.Context, frame []byte, timeout time.Duration) (bool, error) {
	if !c.IsOpen() {
		return false, net.ErrClosed
	}
	return writeNetwork(ctx, c.conn, timeout, func(ctx context.Context) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		n, err := c.conn.WriteToUDPAddrPort(frame, c.remote)
		return n > 0, err
	})
}

func (c *UDPConn) Read(buf []byte, deadline time.Time) (int, error) {
	if !c.IsOpen() {
		return 0, net.ErrClosed
	}
	if err := c.conn.SetReadDeadline(deadline); err != nil {
		return 0, err
	}
	for {
		n, _, flags, from, err := c.conn.ReadMsgUDPAddrPort(buf, nil)
		if err != nil {
			return 0, err
		}
		if c.strictSource && from != c.remote {
			continue
		}
		if flags&unix.MSG_TRUNC != 0 {
			return n, io.ErrShortBuffer
		}
		return n, nil
	}
}
