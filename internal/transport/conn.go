// Package transport owns the physical connection for a single channel worker.
package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

type Mode string

const (
	ModeRTU        Mode = "rtu"
	ModeTCP        Mode = "tcp"
	ModeRTUOverTCP Mode = "rtu_over_tcp"
	ModeRTUOverUDP Mode = "rtu_over_udp"
)

// Conn is owned by one channel worker and is not safe for concurrent use.
// Read returns bytes from the stream, or one whole datagram in UDP mode.
// FlushInput discards queued input before the next request.
// Write sends the complete frame within the given timeout and context.
type Conn interface {
	Open(ctx context.Context) error
	Close() error
	IsOpen() bool
	FlushInput() error
	Write(ctx context.Context, frame []byte, timeout time.Duration) error
	Read(buf []byte, deadline time.Time) (int, error)
	Mode() Mode
}

// WriteFrame reports whether any bytes were or may have been sent. An error
// from a transport without byte-count evidence leaves delivery uncertain.
func WriteFrame(ctx context.Context, conn Conn, frame []byte, timeout time.Duration) (bool, error) {
	if writer, ok := conn.(interface {
		WriteFrame(context.Context, []byte, time.Duration) (bool, error)
	}); ok {
		return writer.WriteFrame(ctx, frame, timeout)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return true, conn.Write(ctx, frame, timeout)
}

func writeAll(ctx context.Context, w io.Writer, frame []byte) (bool, error) {
	sent := false
	for len(frame) > 0 {
		if err := ctx.Err(); err != nil {
			return sent, err
		}
		n, err := w.Write(frame)
		sent = sent || n > 0
		if err != nil {
			return sent, err
		}
		if n == 0 {
			return sent, io.ErrShortWrite
		}
		frame = frame[n:]
	}
	return sent, nil
}

func writeNetwork(ctx context.Context, conn net.Conn, timeout time.Duration, write func(context.Context) (bool, error)) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	deadline, _ := ctx.Deadline()
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return false, err
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = conn.SetWriteDeadline(time.Now())
		close(done)
	})
	sent, err := write(ctx)
	if !stop() {
		<-done
	}
	if ctx.Err() != nil {
		return sent, ctx.Err()
	}
	return sent, err
}

func drainSocket(conn syscall.Conn, stream bool) error {
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}
	var drainErr error
	// Bound the work if arrivals keep the queue perpetually readable.
	deadline := time.Now().Add(20 * time.Millisecond)
	err = raw.Control(func(fd uintptr) {
		var buf [4096]byte
		for time.Now().Before(deadline) {
			n, _, err := unix.Recvfrom(int(fd), buf[:], unix.MSG_DONTWAIT)
			switch {
			case errors.Is(err, unix.EINTR):
				continue
			case errors.Is(err, unix.EAGAIN), errors.Is(err, unix.EWOULDBLOCK):
				return
			case err != nil:
				drainErr = err
				return
			case n == 0 && stream:
				drainErr = io.EOF
				return
			}
		}
		drainErr = os.ErrDeadlineExceeded
	})
	if err != nil {
		return err
	}
	return drainErr
}
