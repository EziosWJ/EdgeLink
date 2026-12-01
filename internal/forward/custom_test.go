package forward

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
)

func newTestCustomAdapter(t *testing.T, kind string, custom *config.CustomProtocol) Adapter {
	t.Helper()
	target := config.ForwardTarget{ID: "fwd_" + kind, Name: kind, Enabled: true, Type: kind}
	switch kind {
	case tcpCustomKind:
		target.TCPCustom = custom
	case udpCustomKind:
		target.UDPCustom = custom
	default:
		t.Fatalf("unsupported custom adapter kind %q", kind)
	}
	adapter, err := NewAdapter(target)
	if err != nil {
		t.Fatalf("new %s adapter: %v", kind, err)
	}
	t.Cleanup(func() {
		if err := adapter.Close(); err != nil {
			t.Errorf("close %s adapter: %v", kind, err)
		}
	})
	return adapter
}

// customTCPTestServer accepts any number of connections and runs handler for
// each in its own goroutine. Handlers must not call testing.T.
type customTCPTestServer struct {
	listener net.Listener
	mu       sync.Mutex
	accepted int
}

func startCustomTCPTestServer(t *testing.T, handler func(conn net.Conn, index int)) *customTCPTestServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	server := &customTCPTestServer{listener: listener}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			server.mu.Lock()
			index := server.accepted
			server.accepted++
			server.mu.Unlock()
			go func(conn net.Conn, index int) {
				defer conn.Close()
				handler(conn, index)
			}(conn, index)
		}
	}()
	t.Cleanup(func() { _ = listener.Close() })
	return server
}

func (s *customTCPTestServer) hostPort(t *testing.T) (string, int) {
	t.Helper()
	return customSplitHostPort(t, s.listener.Addr().String())
}

func (s *customTCPTestServer) acceptedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.accepted
}

func customSplitHostPort(t *testing.T, address string) (string, int) {
	t.Helper()
	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		t.Fatalf("split host/port %q: %v", address, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatalf("parse port %q: %v", portText, err)
	}
	return host, port
}

func readCustomTCPRequest(conn net.Conn) ([]byte, error) {
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	buffer := make([]byte, 4096)
	n, err := conn.Read(buffer)
	if err != nil {
		return nil, err
	}
	return bytes.Clone(buffer[:n]), nil
}

func TestTCPCustomMatchAckAndReconnect(t *testing.T) {
	server := startCustomTCPTestServer(t, func(conn net.Conn, index int) {
		for {
			if _, err := readCustomTCPRequest(conn); err != nil {
				return
			}
			if index == 0 {
				// Withhold the acknowledgement on the first connection; the
				// client must time out, close it and dial again next time.
				time.Sleep(250 * time.Millisecond)
				return
			}
			time.Sleep(5 * time.Millisecond)
			if _, err := conn.Write([]byte{0x06, 0x02}); err != nil {
				return
			}
		}
	})
	host, port := server.hostPort(t)
	adapter := newTestCustomAdapter(t, tcpCustomKind, &config.CustomProtocol{
		Host: host, Port: port, AckMode: "match", AckHex: "0602", AckTimeoutMS: 100,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := adapter.Send(ctx, Message{MsgID: "m1", Payload: []byte("first")})
	if err == nil {
		t.Fatal("send with withheld ack returned nil")
	}
	if IsPermanent(err) {
		t.Fatalf("ack timeout was marked permanent: %v", err)
	}
	if err := adapter.Send(ctx, Message{MsgID: "m2", Payload: []byte("second")}); err != nil {
		t.Fatalf("send after reconnect: %v", err)
	}
	// A healthy connection is reused for the next exchange.
	if err := adapter.Send(ctx, Message{MsgID: "m3", Payload: []byte("third")}); err != nil {
		t.Fatalf("send on reconnected socket: %v", err)
	}
	waitFor(t, 2*time.Second, "two accepted TCP connections", func() bool {
		return server.acceptedCount() >= 2
	})
	if count := server.acceptedCount(); count != 2 {
		t.Fatalf("accepted %d connections, want 2 (one timeout reconnect)", count)
	}
}

func TestTCPCustomMatchRoutesUnsolicitedFrame(t *testing.T) {
	const (
		downlink   = "PING"
		handlerAck = "ACK!"
	)
	serverErrors := make(chan error, 1)
	server := startCustomTCPTestServer(t, func(conn net.Conn, _ int) {
		if _, err := readCustomTCPRequest(conn); err != nil {
			return
		}
		if _, err := conn.Write([]byte(downlink)); err != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		ack := make([]byte, len(handlerAck))
		if _, err := io.ReadFull(conn, ack); err != nil {
			serverErrors <- fmt.Errorf("read handler ack: %w", err)
			return
		}
		if string(ack) != handlerAck {
			serverErrors <- fmt.Errorf("handler ack = %q, want %q", ack, handlerAck)
			return
		}
		_, _ = conn.Write([]byte{0x4f, 0x4b})
	})
	host, port := server.hostPort(t)
	adapter := newTestCustomAdapter(t, tcpCustomKind, &config.CustomProtocol{
		Host: host, Port: port, AckMode: "match", AckHex: "4f4b", AckTimeoutMS: 1000,
	})

	frames := make(chan []byte, 1)
	controlCtx, stopControl := context.WithCancel(context.Background())
	defer stopControl()
	go func() {
		_ = adapter.(ControlReceiver).ReceiveControl(controlCtx,
			func(_ context.Context, raw []byte) ([]byte, error) {
				frames <- bytes.Clone(raw)
				return []byte(handlerAck), nil
			})
	}()
	concrete := adapter.(*tcpCustomAdapter)
	waitFor(t, time.Second, "control handler registration", func() bool {
		return concrete.handlerSnapshot() != nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := adapter.Send(ctx, Message{MsgID: "m1", Payload: []byte("request")}); err != nil {
		t.Fatalf("send after unsolicited frame: %v", err)
	}
	select {
	case raw := <-frames:
		if string(raw) != downlink {
			t.Fatalf("control handler received %q, want %q", raw, downlink)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("control handler did not receive the unsolicited frame")
	}
	select {
	case err := <-serverErrors:
		t.Fatalf("server: %v", err)
	default:
	}
}

func TestTCPCustomNoneReturnsAfterWrite(t *testing.T) {
	received := make(chan []byte, 1)
	server := startCustomTCPTestServer(t, func(conn net.Conn, _ int) {
		payload, err := readCustomTCPRequest(conn)
		if err != nil {
			return
		}
		received <- payload
	})
	host, port := server.hostPort(t)
	adapter := newTestCustomAdapter(t, tcpCustomKind, &config.CustomProtocol{
		Host: host, Port: port, AckMode: "none",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	payload := []byte("fire-and-forget")
	if err := adapter.Send(ctx, Message{MsgID: "m1", Payload: payload}); err != nil {
		t.Fatalf("send in none mode: %v", err)
	}
	select {
	case got := <-received:
		if !bytes.Equal(got, payload) {
			t.Fatalf("server received %q, want %q", got, payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not receive the payload")
	}
}

func TestTCPCustomNoneDeliversDownlinkFrame(t *testing.T) {
	const downlink = "downlink-frame"
	server := startCustomTCPTestServer(t, func(conn net.Conn, _ int) {
		if _, err := readCustomTCPRequest(conn); err != nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
		_, _ = conn.Write([]byte(downlink))
	})
	host, port := server.hostPort(t)
	adapter := newTestCustomAdapter(t, tcpCustomKind, &config.CustomProtocol{
		Host: host, Port: port, AckMode: "none",
	})

	frames := make(chan []byte, 1)
	controlCtx, stopControl := context.WithCancel(context.Background())
	defer stopControl()
	go func() {
		_ = adapter.(ControlReceiver).ReceiveControl(controlCtx,
			func(_ context.Context, raw []byte) ([]byte, error) {
				frames <- bytes.Clone(raw)
				return nil, nil
			})
	}()
	concrete := adapter.(*tcpCustomAdapter)
	waitFor(t, time.Second, "control handler registration", func() bool {
		return concrete.handlerSnapshot() != nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := adapter.Send(ctx, Message{MsgID: "m1", Payload: []byte("request")}); err != nil {
		t.Fatalf("send in none mode: %v", err)
	}
	select {
	case raw := <-frames:
		if string(raw) != downlink {
			t.Fatalf("control handler received %q, want %q", raw, downlink)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("control handler did not receive the downlink frame")
	}
}

func TestTCPCustomReconnectsAfterBrokerClose(t *testing.T) {
	server := startCustomTCPTestServer(t, func(conn net.Conn, index int) {
		if _, err := readCustomTCPRequest(conn); err != nil {
			return
		}
		if index == 0 {
			// Close the connection without acknowledging.
			return
		}
		_, _ = conn.Write([]byte{0xaa})
	})
	host, port := server.hostPort(t)
	adapter := newTestCustomAdapter(t, tcpCustomKind, &config.CustomProtocol{
		Host: host, Port: port, AckMode: "match", AckHex: "aa", AckTimeoutMS: 500,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := adapter.Send(ctx, Message{MsgID: "m1", Payload: []byte("first")}); err == nil {
		t.Fatal("send over a closed connection returned nil")
	}
	if err := adapter.Send(ctx, Message{MsgID: "m2", Payload: []byte("second")}); err != nil {
		t.Fatalf("send after broker close: %v", err)
	}
	waitFor(t, 2*time.Second, "two accepted TCP connections", func() bool {
		return server.acceptedCount() >= 2
	})
}

// customUDPTestServer processes datagrams synchronously so a handler can read
// the reply to a pushed frame without racing the accept loop. Handlers must
// not call testing.T.
type customUDPTestServer struct {
	conn *net.UDPConn
}

func startCustomUDPTestServer(t *testing.T, handler func(conn *net.UDPConn, payload []byte, peer *net.UDPAddr, index int)) *customUDPTestServer {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen udp: %v", err)
	}
	server := &customUDPTestServer{conn: conn}
	go func() {
		buffer := make([]byte, 65535)
		for index := 0; ; index++ {
			n, peer, err := conn.ReadFromUDP(buffer)
			if err != nil {
				return
			}
			handler(conn, bytes.Clone(buffer[:n]), peer, index)
		}
	}()
	t.Cleanup(func() { _ = conn.Close() })
	return server
}

func (s *customUDPTestServer) hostPort(t *testing.T) (string, int) {
	t.Helper()
	return customSplitHostPort(t, s.conn.LocalAddr().String())
}

func TestUDPCustomMatchAck(t *testing.T) {
	server := startCustomUDPTestServer(t, func(conn *net.UDPConn, _ []byte, peer *net.UDPAddr, _ int) {
		_, _ = conn.WriteToUDP([]byte{0x06, 0x02}, peer)
	})
	host, port := server.hostPort(t)
	adapter := newTestCustomAdapter(t, udpCustomKind, &config.CustomProtocol{
		Host: host, Port: port, AckMode: "match", AckHex: "0602", AckTimeoutMS: 500,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := adapter.Send(ctx, Message{MsgID: "m1", Payload: []byte("request")}); err != nil {
		t.Fatalf("send with matching datagram ack: %v", err)
	}
}

func TestUDPCustomMatchTimeoutIsRetryable(t *testing.T) {
	server := startCustomUDPTestServer(t, func(*net.UDPConn, []byte, *net.UDPAddr, int) {})
	host, port := server.hostPort(t)
	adapter := newTestCustomAdapter(t, udpCustomKind, &config.CustomProtocol{
		Host: host, Port: port, AckMode: "match", AckHex: "0602", AckTimeoutMS: 100,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	start := time.Now()
	err := adapter.Send(ctx, Message{MsgID: "m1", Payload: []byte("request")})
	if err == nil {
		t.Fatal("send without an ack datagram returned nil")
	}
	if IsPermanent(err) {
		t.Fatalf("ack timeout was marked permanent: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 50*time.Millisecond {
		t.Fatalf("send returned after %s, before the 100ms ack timeout", elapsed)
	}
}

func TestUDPCustomMatchRoutesUnrelatedDatagram(t *testing.T) {
	const (
		downlink   = "PING"
		handlerAck = "ACK!"
	)
	serverErrors := make(chan error, 1)
	server := startCustomUDPTestServer(t, func(conn *net.UDPConn, _ []byte, peer *net.UDPAddr, _ int) {
		if _, err := conn.WriteToUDP([]byte(downlink), peer); err != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		buffer := make([]byte, 64)
		n, _, err := conn.ReadFromUDP(buffer)
		_ = conn.SetReadDeadline(time.Time{})
		if err != nil {
			serverErrors <- fmt.Errorf("read handler ack: %w", err)
			return
		}
		if string(buffer[:n]) != handlerAck {
			serverErrors <- fmt.Errorf("handler ack = %q, want %q", buffer[:n], handlerAck)
			return
		}
		_, _ = conn.WriteToUDP([]byte{0x4f, 0x4b}, peer)
	})
	host, port := server.hostPort(t)
	adapter := newTestCustomAdapter(t, udpCustomKind, &config.CustomProtocol{
		Host: host, Port: port, AckMode: "match", AckHex: "4f4b", AckTimeoutMS: 1000,
	})

	frames := make(chan []byte, 1)
	controlCtx, stopControl := context.WithCancel(context.Background())
	defer stopControl()
	go func() {
		_ = adapter.(ControlReceiver).ReceiveControl(controlCtx,
			func(_ context.Context, raw []byte) ([]byte, error) {
				frames <- bytes.Clone(raw)
				return []byte(handlerAck), nil
			})
	}()
	concrete := adapter.(*udpCustomAdapter)
	waitFor(t, time.Second, "control handler registration", func() bool {
		return concrete.handlerSnapshot() != nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := adapter.Send(ctx, Message{MsgID: "m1", Payload: []byte("request")}); err != nil {
		t.Fatalf("send after unrelated datagram: %v", err)
	}
	select {
	case raw := <-frames:
		if string(raw) != downlink {
			t.Fatalf("control handler received %q, want %q", raw, downlink)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("control handler did not receive the unrelated datagram")
	}
	select {
	case err := <-serverErrors:
		t.Fatalf("server: %v", err)
	default:
	}
}

func TestUDPCustomNoneDeliversDownlinkDatagram(t *testing.T) {
	const downlink = "pushed-frame"
	server := startCustomUDPTestServer(t, func(conn *net.UDPConn, _ []byte, peer *net.UDPAddr, _ int) {
		_, _ = conn.WriteToUDP([]byte(downlink), peer)
	})
	host, port := server.hostPort(t)
	adapter := newTestCustomAdapter(t, udpCustomKind, &config.CustomProtocol{
		Host: host, Port: port, AckMode: "none",
	})

	frames := make(chan []byte, 1)
	controlCtx, stopControl := context.WithCancel(context.Background())
	defer stopControl()
	go func() {
		_ = adapter.(ControlReceiver).ReceiveControl(controlCtx,
			func(_ context.Context, raw []byte) ([]byte, error) {
				frames <- bytes.Clone(raw)
				return nil, nil
			})
	}()
	concrete := adapter.(*udpCustomAdapter)
	waitFor(t, time.Second, "control handler registration", func() bool {
		return concrete.handlerSnapshot() != nil
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := adapter.Send(ctx, Message{MsgID: "m1", Payload: []byte("request")}); err != nil {
		t.Fatalf("send in none mode: %v", err)
	}
	select {
	case raw := <-frames:
		if string(raw) != downlink {
			t.Fatalf("control handler received %q, want %q", raw, downlink)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("control handler did not receive the pushed datagram")
	}
}

func TestUDPCustomRejectsOversizePayload(t *testing.T) {
	adapter := newTestCustomAdapter(t, udpCustomKind, &config.CustomProtocol{
		Host: "127.0.0.1", Port: 9, AckMode: "none",
	})
	err := adapter.Send(context.Background(), Message{
		MsgID:   "m1",
		Payload: bytes.Repeat([]byte{0x01}, customUDPDatagramLimit+1),
	})
	if !IsPermanent(err) {
		t.Fatalf("oversize payload error = %v, want permanent", err)
	}
}

func TestCustomAdapterConstructorValidation(t *testing.T) {
	base := func() *config.CustomProtocol {
		return &config.CustomProtocol{
			Host: "127.0.0.1", Port: 12345, AckMode: "match", AckHex: "4f4b",
		}
	}
	mutate := func(change func(*config.CustomProtocol)) *config.CustomProtocol {
		custom := base()
		change(custom)
		return custom
	}
	tests := []struct {
		name   string
		kind   string
		custom *config.CustomProtocol
	}{
		{"tcp missing config", tcpCustomKind, nil},
		{"udp missing config", udpCustomKind, nil},
		{"tcp missing host", tcpCustomKind, mutate(func(c *config.CustomProtocol) { c.Host = "  " })},
		{"udp missing host", udpCustomKind, mutate(func(c *config.CustomProtocol) { c.Host = "" })},
		{"tcp zero port", tcpCustomKind, mutate(func(c *config.CustomProtocol) { c.Port = 0 })},
		{"tcp port too high", tcpCustomKind, mutate(func(c *config.CustomProtocol) { c.Port = 70000 })},
		{"udp zero port", udpCustomKind, mutate(func(c *config.CustomProtocol) { c.Port = 0 })},
		{"tcp empty ack mode", tcpCustomKind, mutate(func(c *config.CustomProtocol) { c.AckMode = "" })},
		{"tcp unknown ack mode", tcpCustomKind, mutate(func(c *config.CustomProtocol) { c.AckMode = "sometimes" })},
		{"udp unknown ack mode", udpCustomKind, mutate(func(c *config.CustomProtocol) { c.AckMode = "always" })},
		{"tcp match without expectation", tcpCustomKind, mutate(func(c *config.CustomProtocol) { c.AckHex = "" })},
		{"udp match without expectation", udpCustomKind, mutate(func(c *config.CustomProtocol) { c.AckHex = "" })},
		{"tcp invalid ack hex", tcpCustomKind, mutate(func(c *config.CustomProtocol) { c.AckHex = "zz" })},
		{"udp invalid ack hex", udpCustomKind, mutate(func(c *config.CustomProtocol) { c.AckHex = "abc" })},
		{"tcp invalid ack regex", tcpCustomKind, mutate(func(c *config.CustomProtocol) {
			c.AckHex = ""
			c.AckRegex = "("
		})},
		{"udp invalid ack regex", udpCustomKind, mutate(func(c *config.CustomProtocol) {
			c.AckHex = ""
			c.AckRegex = "[unterminated"
		})},
		{"tcp negative ack length", tcpCustomKind, mutate(func(c *config.CustomProtocol) {
			c.AckHex = ""
			c.AckLength = -1
		})},
		{"udp negative ack length", udpCustomKind, mutate(func(c *config.CustomProtocol) {
			c.AckHex = ""
			c.AckLength = -1
		})},
		{"tcp negative ack timeout", tcpCustomKind, mutate(func(c *config.CustomProtocol) { c.AckTimeoutMS = -1 })},
		{"udp negative ack timeout", udpCustomKind, mutate(func(c *config.CustomProtocol) { c.AckTimeoutMS = -1 })},
		{"udp ack length over datagram limit", udpCustomKind, mutate(func(c *config.CustomProtocol) {
			c.AckHex = ""
			c.AckLength = customUDPDatagramLimit + 1
		})},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			target := config.ForwardTarget{ID: "fwd_invalid", Type: test.kind}
			switch test.kind {
			case tcpCustomKind:
				target.TCPCustom = test.custom
			case udpCustomKind:
				target.UDPCustom = test.custom
			}
			adapter, err := NewAdapter(target)
			if err == nil {
				_ = adapter.Close()
				t.Fatalf("NewAdapter accepted an invalid %s configuration", test.kind)
			}
			if adapter != nil {
				t.Fatalf("NewAdapter returned an adapter alongside error %v", err)
			}
		})
	}
}

func TestCustomAdapterRegistersKinds(t *testing.T) {
	tests := []struct {
		name   string
		kind   string
		custom *config.CustomProtocol
	}{
		{"tcp match hex", tcpCustomKind, &config.CustomProtocol{
			Host: "127.0.0.1", Port: 12345, AckMode: "match", AckHex: "06 02",
		}},
		{"tcp match regex", tcpCustomKind, &config.CustomProtocol{
			Host: "127.0.0.1", Port: 12345, AckMode: "match", AckRegex: "^OK$",
		}},
		{"tcp match length", tcpCustomKind, &config.CustomProtocol{
			Host: "127.0.0.1", Port: 12345, AckMode: "match", AckLength: 8,
		}},
		{"tcp none", tcpCustomKind, &config.CustomProtocol{
			Host: "127.0.0.1", Port: 12345, AckMode: "none",
		}},
		{"udp match hex", udpCustomKind, &config.CustomProtocol{
			Host: "127.0.0.1", Port: 12345, AckMode: "match", AckHex: "0x0602",
		}},
		{"udp match regex", udpCustomKind, &config.CustomProtocol{
			Host: "127.0.0.1", Port: 12345, AckMode: "match", AckRegex: "^OK$",
		}},
		{"udp match length at limit", udpCustomKind, &config.CustomProtocol{
			Host: "127.0.0.1", Port: 12345, AckMode: "match", AckLength: customUDPDatagramLimit,
		}},
		{"udp none", udpCustomKind, &config.CustomProtocol{
			Host: "127.0.0.1", Port: 12345, AckMode: "none",
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			adapter := newTestCustomAdapter(t, test.kind, test.custom)
			switch test.kind {
			case tcpCustomKind:
				concrete := adapter.(*tcpCustomAdapter)
				if test.custom.AckTimeoutMS == 0 && concrete.matcher.timeout != customDefaultAckWait {
					t.Fatalf("default ack timeout = %s, want %s", concrete.matcher.timeout, customDefaultAckWait)
				}
			case udpCustomKind:
				concrete := adapter.(*udpCustomAdapter)
				if test.custom.AckTimeoutMS == 0 && concrete.matcher.timeout != customDefaultAckWait {
					t.Fatalf("default ack timeout = %s, want %s", concrete.matcher.timeout, customDefaultAckWait)
				}
			}
		})
	}
}
