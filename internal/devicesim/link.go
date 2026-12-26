// Package devicesim runs isolated, resettable package scenarios and offline replay.
package devicesim

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"time"
)

type endpoint interface {
	io.ReadWriteCloser
	SetDeadline(time.Time) error
}
type link struct{ client, server endpoint }

func (l link) close() { l.client.Close(); l.server.Close() }

// Never resolve a package-supplied endpoint. Both peers must belong to this run.
func connect(ctx context.Context, mode string) (link, error) {
	switch mode {
	case "rtu":
		return pty()
	case "tcp":
		ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			return link{}, err
		}
		defer ln.Close()
		if d, ok := ctx.Deadline(); ok {
			ln.SetDeadline(d)
		}
		client, err := new(net.Dialer).DialContext(ctx, "tcp4", ln.Addr().String())
		if err != nil {
			return link{}, err
		}
		server, err := ln.AcceptTCP()
		if err != nil {
			client.Close()
			return link{}, err
		}
		if server.RemoteAddr().String() != client.LocalAddr().String() {
			client.Close()
			server.Close()
			return link{}, fmt.Errorf("unexpected loopback peer")
		}
		return link{client, server}, nil
	default:
		return link{}, fmt.Errorf("unsupported target %q: only tcp or rtu", mode)
	}
}

func transfer(ctx context.Context, from, to endpoint, frame []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return fmt.Errorf("missing deadline")
	}
	if err := from.SetDeadline(deadline); err != nil {
		return err
	}
	if err := to.SetDeadline(deadline); err != nil {
		return err
	}
	n, err := from.Write(frame)
	if err != nil {
		return err
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	got := make([]byte, n)
	if _, err = io.ReadFull(to, got); err != nil {
		return err
	}
	if !bytes.Equal(got, frame) {
		return fmt.Errorf("wire mismatch: %x", got)
	}
	return nil
}
