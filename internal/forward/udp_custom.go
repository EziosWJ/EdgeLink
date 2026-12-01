package forward

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
)

func init() {
	RegisterAdapter(udpCustomKind, newUDPCustomAdapter)
}

// udpCustomAdapter is a UDP custom-message delivery target.
//
// Each Send writes exactly one datagram. Payloads larger than 1400 bytes are
// rejected as permanent failures so a misconfigured target cannot spin in the
// retry loop, and ack_length is capped at the same limit at construction time.
//
// In ack_mode "match" a Send succeeds only once a datagram satisfying ack_hex,
// ack_regex or ack_length arrives within ack_timeout_ms (default 2000 ms); a
// timeout is retryable. In ack_mode "none" a written datagram is the only
// guarantee: there is no application-level acknowledgement, so delivery is
// explicitly best-effort.
//
// Datagrams that do not match the expected acknowledgement are handed to the
// ControlHandler installed with ReceiveControl as raw bytes, and the handler's
// returned acknowledgement is written back as one datagram. The forward
// package's manager expects its JSON control envelope; Lua-based frame parsing
// is not part of the CustomProtocol schema.
type udpCustomAdapter struct {
	address string
	ackMode string
	matcher ackMatcher

	// sendMu serializes Send so one request/ack exchange is in flight.
	sendMu sync.Mutex
	// mu guards conn, downlinkConn and closed. It is never held across I/O.
	mu           sync.Mutex
	conn         net.Conn
	downlinkConn net.Conn
	closed       bool

	handlerMu sync.RWMutex
	handler   ControlHandler

	ctx       context.Context
	cancel    context.CancelFunc
	loops     sync.WaitGroup
	closeOnce sync.Once
}

func newUDPCustomAdapter(target config.ForwardTarget) (Adapter, error) {
	settings, err := resolveCustomProtocol(target.UDPCustom, udpCustomKind, target.ID)
	if err != nil {
		return nil, err
	}
	if settings.matcher.length > customUDPDatagramLimit {
		return nil, fmt.Errorf("forward: udp_custom target %q: ack_length %d exceeds the %d-byte datagram limit",
			target.ID, settings.matcher.length, customUDPDatagramLimit)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &udpCustomAdapter{
		address: settings.address,
		ackMode: settings.ackMode,
		matcher: settings.matcher,
		ctx:     ctx,
		cancel:  cancel,
	}, nil
}

// Send writes one datagram and, in "match" mode, waits for the acknowledgement.
func (a *udpCustomAdapter) Send(ctx context.Context, msg Message) error {
	if len(msg.Payload) > customUDPDatagramLimit {
		return Permanent(fmt.Errorf("forward: udp_custom payload of %d bytes exceeds the %d-byte datagram limit",
			len(msg.Payload), customUDPDatagramLimit))
	}

	a.sendMu.Lock()
	defer a.sendMu.Unlock()

	conn, err := a.ensureConn(ctx)
	if err != nil {
		return err
	}
	if err := a.writeDatagram(ctx, conn, msg.Payload); err != nil {
		a.invalidate(conn)
		return fmt.Errorf("forward: udp_custom write to %s: %w", a.address, err)
	}
	if a.ackMode == "none" {
		a.startDownlink(conn)
		return nil
	}
	return a.waitAck(ctx, conn)
}

// ReceiveControl installs the downlink handler and blocks until ctx is done or
// the adapter is closed. In ack_mode "none" a background read loop started with
// the next connection forwards unsolicited datagrams; in ack_mode "match"
// datagrams are routed by the acknowledgement wait itself.
func (a *udpCustomAdapter) ReceiveControl(ctx context.Context, handler ControlHandler) error {
	if handler == nil {
		return errors.New("forward: udp_custom control handler is nil")
	}
	a.handlerMu.Lock()
	a.handler = handler
	a.handlerMu.Unlock()

	a.mu.Lock()
	conn := a.conn
	closed := a.closed
	a.mu.Unlock()
	if closed {
		return errors.New("forward: udp_custom adapter is closed")
	}
	if conn != nil {
		a.startDownlink(conn)
	}
	select {
	case <-ctx.Done():
	case <-a.ctx.Done():
	}
	return nil
}

// Close closes the socket and stops the downlink loop. It is idempotent and
// does not wait indefinitely for a handler that refuses to return.
func (a *udpCustomAdapter) Close() error {
	a.closeOnce.Do(func() {
		a.cancel()
		a.mu.Lock()
		a.closed = true
		conn := a.conn
		a.conn = nil
		a.downlinkConn = nil
		a.mu.Unlock()
		if conn != nil {
			_ = conn.Close()
		}
		customWaitGroupBounded(&a.loops, customCloseWait)
	})
	return nil
}

func (a *udpCustomAdapter) ensureConn(ctx context.Context) (net.Conn, error) {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil, errors.New("forward: udp_custom adapter is closed")
	}
	if a.conn != nil {
		conn := a.conn
		a.mu.Unlock()
		return conn, nil
	}
	a.mu.Unlock()

	dialer := net.Dialer{Timeout: customConnectTimeout}
	conn, err := dialer.DialContext(ctx, "udp", a.address)
	if err != nil {
		return nil, fmt.Errorf("forward: udp_custom dial %s: %w", a.address, err)
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		_ = conn.Close()
		return nil, errors.New("forward: udp_custom adapter is closed")
	}
	if a.conn != nil {
		existing := a.conn
		a.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	a.conn = conn
	a.mu.Unlock()
	return conn, nil
}

// writeDatagram writes one complete datagram.
func (a *udpCustomAdapter) writeDatagram(ctx context.Context, conn net.Conn, payload []byte) error {
	deadline := time.Now().Add(customConnectTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	defer conn.SetWriteDeadline(time.Time{})
	n, err := conn.Write(payload)
	if err != nil {
		return err
	}
	if n != len(payload) {
		return io.ErrShortWrite
	}
	return nil
}

// waitAck reads datagrams until one configured expectation matches. Unrelated
// datagrams are handed to the control handler and reading continues.
func (a *udpCustomAdapter) waitAck(ctx context.Context, conn net.Conn) error {
	timeout := a.matcher.timeout
	deadline := time.Now().Add(timeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := conn.SetReadDeadline(deadline); err != nil {
		return fmt.Errorf("forward: udp_custom set ack deadline: %w", err)
	}
	stop := context.AfterFunc(ctx, func() {
		_ = conn.SetReadDeadline(time.Now())
	})
	defer stop()
	defer conn.SetReadDeadline(time.Time{})

	buffer := make([]byte, 65535)
	for {
		n, err := conn.Read(buffer)
		if n > 0 {
			datagram := bytes.Clone(buffer[:n])
			if a.matcher.matches(datagram) {
				return nil
			}
			a.dispatch(a.ctx, conn, datagram)
		}
		if err != nil {
			return fmt.Errorf("forward: udp_custom ack not matched within %s: %w", timeout, err)
		}
	}
}

// startDownlink lazily starts the background read loop for a socket. It only
// applies to ack_mode "none"; match mode reads inside Send.
func (a *udpCustomAdapter) startDownlink(conn net.Conn) {
	if a.ackMode != "none" || a.handlerSnapshot() == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed || a.conn != conn || a.downlinkConn == conn {
		return
	}
	a.downlinkConn = conn
	a.loops.Add(1)
	go a.readDownlink(conn)
}

func (a *udpCustomAdapter) readDownlink(conn net.Conn) {
	defer a.loops.Done()
	defer a.invalidate(conn)
	buffer := make([]byte, 65535)
	for {
		n, err := conn.Read(buffer)
		if n > 0 {
			a.dispatch(a.ctx, conn, bytes.Clone(buffer[:n]))
		}
		if err != nil {
			return
		}
	}
}

// dispatch hands one raw downlink datagram to the registered handler and
// writes the returned acknowledgement bytes back to the peer.
func (a *udpCustomAdapter) dispatch(ctx context.Context, conn net.Conn, raw []byte) {
	handler := a.handlerSnapshot()
	if handler == nil {
		return
	}
	ackPayload, err := handler(ctx, raw)
	if err != nil || len(ackPayload) == 0 {
		return
	}
	_ = conn.SetWriteDeadline(time.Now().Add(a.matcher.timeout))
	if writeErr := customWriteAll(conn, ackPayload); writeErr != nil {
		a.invalidate(conn)
		return
	}
	_ = conn.SetWriteDeadline(time.Time{})
}

func (a *udpCustomAdapter) handlerSnapshot() ControlHandler {
	a.handlerMu.RLock()
	defer a.handlerMu.RUnlock()
	return a.handler
}

// invalidate drops conn when it is still the active socket.
func (a *udpCustomAdapter) invalidate(conn net.Conn) {
	a.mu.Lock()
	if a.conn == conn {
		a.conn = nil
	}
	if a.downlinkConn == conn {
		a.downlinkConn = nil
	}
	a.mu.Unlock()
	_ = conn.Close()
}
