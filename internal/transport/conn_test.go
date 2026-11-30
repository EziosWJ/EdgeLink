//go:build linux

package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"go.bug.st/serial"
	"golang.org/x/sys/unix"
)

const ioTimeout = 2 * time.Second

func TestSerialPTY(t *testing.T) {
	// The Linux PTY tests the real driver against a simulated serial device.
	master, err := os.OpenFile("/dev/ptmx", os.O_RDWR|unix.O_NOCTTY|unix.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = master.Close() })
	fd := int(master.Fd())
	index, err := unix.IoctlGetInt(fd, unix.TIOCGPTN)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.IoctlSetPointerInt(fd, unix.TIOCSPTLCK, 0); err != nil {
		t.Fatal(err)
	}
	conn := NewSerial(fmt.Sprintf("/dev/pts/%d", index), serial.Mode{BaudRate: 9600, DataBits: 8})
	ctx := context.Background()
	if err := conn.Open(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	request := []byte{1, 3, 0, 0, 0, 1, 0x84, 0x0a}
	if err := conn.Write(ctx, request, ioTimeout); err != nil {
		t.Fatal(err)
	}
	if err := master.SetReadDeadline(time.Now().Add(ioTimeout)); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(request))
	if _, err := io.ReadFull(master, got); err != nil || !bytes.Equal(got, request) {
		t.Fatalf("PTY received %x, err=%v, want %x", got, err, request)
	}

	// Wait until the noise is readable at the slave before testing the flush.
	if _, err := master.Write([]byte{0xfe, 0xed, 0x42}); err != nil {
		t.Fatal(err)
	}
	if n, err := conn.Read(got[:1], time.Now().Add(ioTimeout)); n != 1 || err != nil || got[0] != 0xfe {
		t.Fatalf("noise probe = %x, n=%d, err=%v", got[0], n, err)
	}
	if err := conn.FlushInput(); err != nil {
		t.Fatal(err)
	}
	if n, err := conn.Read(got, time.Now().Add(40*time.Millisecond)); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("after flush: n=%d, err=%v", n, err)
	}
	if _, err := master.Write([]byte{4, 5, 6}); err != nil {
		t.Fatal(err)
	}
	if n, err := conn.Read(got, time.Now().Add(ioTimeout)); n != 3 || err != nil || !bytes.Equal(got[:n], []byte{4, 5, 6}) {
		t.Fatalf("serial read = %x, n=%d, err=%v", got[:n], n, err)
	}
	if err := conn.Close(); err != nil || conn.IsOpen() {
		t.Fatalf("serial close = %v, open=%v", err, conn.IsOpen())
	}
}

type blockedPort struct {
	serial.Port
	started chan struct{}
	release chan struct{}
	closed  chan struct{}
}

func (p *blockedPort) Write(frame []byte) (int, error) {
	close(p.started)
	<-p.release
	return len(frame), nil
}

func (p *blockedPort) Close() error {
	close(p.closed)
	return nil
}

func TestSerialCancelPendingWrite(t *testing.T) {
	port := &blockedPort{started: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{})}
	defer close(port.release)
	conn := &SerialConn{port: port}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- conn.Write(ctx, []byte{0x42}, ioTimeout) }()
	select {
	case <-port.started:
	case <-time.After(ioTimeout):
		t.Fatal("serial write did not start")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || conn.IsOpen() {
			t.Fatalf("write err=%v, open=%v", err, conn.IsOpen())
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("serial write did not return on cancellation")
	}
	if err := conn.Open(context.Background()); err == nil {
		t.Fatal("port reopened while a previous driver write was pending")
	}
	retired := conn.retiring
	// Release explicitly and wait for the connection's writer to retire the port.
	port.release <- struct{}{}
	select {
	case <-retired:
	case <-time.After(ioTimeout):
		t.Fatal("serial port was not retired")
	}
	select {
	case <-port.closed:
	default:
		t.Fatal("serial port was not closed")
	}
}

func TestUDPFlushIncludesEmptyDatagrams(t *testing.T) {
	peer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	client := NewUDP(peer.LocalAddr().String(), true)
	if err := client.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	target := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: client.conn.LocalAddr().(*net.UDPAddr).Port}
	raw, err := client.conn.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	for _, frame := range [][]byte{nil, {0x42}} {
		if _, err := peer.WriteToUDP(frame, target); err != nil {
			t.Fatal(err)
		}
		// Send completion does not guarantee delivery. Wait until the
		// datagram is queued, without removing it from the socket.
		if err := client.conn.SetReadDeadline(time.Now().Add(ioTimeout)); err != nil {
			t.Fatal(err)
		}
		var buf [16]byte
		var peekErr error
		if err := raw.Read(func(fd uintptr) bool {
			_, _, peekErr = unix.Recvfrom(int(fd), buf[:], unix.MSG_PEEK|unix.MSG_DONTWAIT)
			return !errors.Is(peekErr, unix.EAGAIN) && !errors.Is(peekErr, unix.EINTR)
		}); err != nil || peekErr != nil {
			t.Fatalf("waiting for UDP input: %v, %v", err, peekErr)
		}
		if err := client.conn.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := client.FlushInput(); err != nil {
			t.Fatal(err)
		}
		if n, err := client.Read(buf[:], time.Now().Add(40*time.Millisecond)); n != 0 || !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("after UDP flush of %x: n=%d, err=%v", frame, n, err)
		}
	}
}
