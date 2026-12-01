package forward

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
)

const (
	tcpCustomKind = "tcp_custom"
	udpCustomKind = "udp_custom"

	customConnectTimeout = 3 * time.Second
	customDefaultAckWait = 2 * time.Second
	customReadBuffer     = 4096
	customCloseWait      = 2 * time.Second

	// customUDPDatagramLimit matches the contract recommendation of <= 1400
	// bytes per UDP datagram to avoid IP fragmentation.
	customUDPDatagramLimit = 1400
)

// ackMatcher holds the application-level acknowledgement expectations for the
// custom TCP/UDP adapters. At least one expectation must be configured when the
// acknowledgement mode is "match"; when several are configured any one of them
// may satisfy the wait.
type ackMatcher struct {
	// hex is matched against the received bytes as an exact prefix.
	hex []byte
	// regex is compiled from ack_regex and applied to the received bytes as text.
	regex *regexp.Regexp
	// length succeeds once at least this many bytes have been received.
	length int
	// timeout bounds the whole acknowledgement wait.
	timeout time.Duration
}

func (m ackMatcher) empty() bool {
	return len(m.hex) == 0 && m.regex == nil && m.length == 0
}

// matches reports whether data already satisfies one configured expectation.
func (m ackMatcher) matches(data []byte) bool {
	if len(m.hex) > 0 && bytes.HasPrefix(data, m.hex) {
		return true
	}
	if m.regex != nil && m.regex.Match(data) {
		return true
	}
	if m.length > 0 && len(data) >= m.length {
		return true
	}
	return false
}

// couldExtend reports whether more bytes could still turn data into a match.
// It is used to avoid handing a partial acknowledgement to the downlink
// control handler. Regular expressions cannot be partially evaluated, so a
// non-matching regex candidate is treated as complete.
func (m ackMatcher) couldExtend(data []byte) bool {
	if len(m.hex) > len(data) && bytes.HasPrefix(m.hex, data) {
		return true
	}
	return m.length > len(data)
}

type customProtocolSettings struct {
	address string
	ackMode string
	matcher ackMatcher
}

// resolveCustomProtocol validates one tcp_custom/udp_custom configuration and
// fills in the contract defaults.
func resolveCustomProtocol(custom *config.CustomProtocol, kind, targetID string) (customProtocolSettings, error) {
	label := fmt.Sprintf("forward: %s target %q", kind, targetID)
	if custom == nil {
		return customProtocolSettings{}, fmt.Errorf("%s: %s configuration is required", label, kind)
	}
	host := strings.TrimSpace(custom.Host)
	if host == "" {
		return customProtocolSettings{}, fmt.Errorf("%s: host is required", label)
	}
	if custom.Port < 1 || custom.Port > 65535 {
		return customProtocolSettings{}, fmt.Errorf("%s: port %d is outside 1-65535", label, custom.Port)
	}
	mode := custom.AckMode
	if mode != "match" && mode != "none" {
		return customProtocolSettings{}, fmt.Errorf("%s: ack_mode %q must be \"match\" or \"none\"", label, custom.AckMode)
	}
	matcher := ackMatcher{length: custom.AckLength, timeout: customDefaultAckWait}
	if custom.AckTimeoutMS < 0 {
		return customProtocolSettings{}, fmt.Errorf("%s: ack_timeout_ms cannot be negative", label)
	}
	if custom.AckTimeoutMS > 0 {
		matcher.timeout = time.Duration(custom.AckTimeoutMS) * time.Millisecond
	}
	if custom.AckLength < 0 {
		return customProtocolSettings{}, fmt.Errorf("%s: ack_length cannot be negative", label)
	}
	if strings.TrimSpace(custom.AckHex) != "" {
		decoded, err := decodeAckHex(custom.AckHex)
		if err != nil {
			return customProtocolSettings{}, fmt.Errorf("%s: invalid ack_hex: %w", label, err)
		}
		matcher.hex = decoded
	}
	if custom.AckRegex != "" {
		compiled, err := regexp.Compile(custom.AckRegex)
		if err != nil {
			return customProtocolSettings{}, fmt.Errorf("%s: invalid ack_regex: %w", label, err)
		}
		matcher.regex = compiled
	}
	if mode == "match" && matcher.empty() {
		return customProtocolSettings{}, fmt.Errorf(
			"%s: ack_mode \"match\" requires at least one of ack_hex, ack_regex or ack_length", label)
	}
	return customProtocolSettings{
		address: net.JoinHostPort(host, strconv.Itoa(custom.Port)),
		ackMode: mode,
		matcher: matcher,
	}, nil
}

// decodeAckHex decodes a hex expectation, tolerating an optional 0x prefix and
// whitespace/colon/dash separators for readability.
func decodeAckHex(value string) ([]byte, error) {
	trimmed := strings.TrimSpace(value)
	if len(trimmed) >= 2 && (trimmed[:2] == "0x" || trimmed[:2] == "0X") {
		trimmed = trimmed[2:]
	}
	trimmed = strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\t', '\r', '\n', ':', '-':
			return -1
		}
		return r
	}, trimmed)
	if trimmed == "" {
		return nil, errors.New("no hex digits")
	}
	decoded, err := hex.DecodeString(trimmed)
	if err != nil {
		return nil, err
	}
	if len(decoded) == 0 {
		return nil, errors.New("no bytes")
	}
	return decoded, nil
}

func init() {
	RegisterAdapter(tcpCustomKind, newTCPCustomAdapter)
}

// tcpCustomAdapter is a long-lived TCP custom-message delivery target.
//
// In ack_mode "match" a Send succeeds only after the configured acknowledgement
// arrives within ack_timeout_ms (default 2000 ms); a timeout or connection loss
// closes the connection so the next Send reconnects and the queue row is
// retried. In ack_mode "none" a fully written payload is the only guarantee:
// there is no application-level acknowledgement, so delivery is explicitly
// best-effort.
//
// Received bytes that do not complete an acknowledgement are treated as
// downlink control frames. They are handed to the ControlHandler installed with
// ReceiveControl as raw bytes, and the handler's returned acknowledgement is
// written back on the same connection. The forward package's manager expects
// its JSON control envelope; Lua-based frame parsing is not part of the
// CustomProtocol schema.
type tcpCustomAdapter struct {
	address        string
	connectTimeout time.Duration
	ackMode        string
	matcher        ackMatcher

	// sendMu serializes Send so a connection carries one request/ack exchange
	// at a time.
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

func newTCPCustomAdapter(target config.ForwardTarget) (Adapter, error) {
	settings, err := resolveCustomProtocol(target.TCPCustom, tcpCustomKind, target.ID)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &tcpCustomAdapter{
		address:        settings.address,
		connectTimeout: customConnectTimeout,
		ackMode:        settings.ackMode,
		matcher:        settings.matcher,
		ctx:            ctx,
		cancel:         cancel,
	}, nil
}

// Send writes one payload and, in "match" mode, waits for the acknowledgement.
func (a *tcpCustomAdapter) Send(ctx context.Context, msg Message) error {
	a.sendMu.Lock()
	defer a.sendMu.Unlock()

	conn, err := a.ensureConn(ctx)
	if err != nil {
		return err
	}
	if err := a.write(ctx, conn, msg.Payload); err != nil {
		a.invalidate(conn)
		return fmt.Errorf("forward: tcp_custom write to %s: %w", a.address, err)
	}
	if a.ackMode == "none" {
		a.startDownlink(conn)
		return nil
	}
	if err := a.waitAck(ctx, conn); err != nil {
		a.invalidate(conn)
		return err
	}
	return nil
}

// ReceiveControl installs the downlink handler and blocks until ctx is done or
// the adapter is closed. In ack_mode "none" a background read loop started with
// the next connection forwards unsolicited frames; in ack_mode "match" frames
// are routed by the acknowledgement wait itself.
func (a *tcpCustomAdapter) ReceiveControl(ctx context.Context, handler ControlHandler) error {
	if handler == nil {
		return errors.New("forward: tcp_custom control handler is nil")
	}
	a.handlerMu.Lock()
	a.handler = handler
	a.handlerMu.Unlock()

	a.mu.Lock()
	conn := a.conn
	closed := a.closed
	a.mu.Unlock()
	if closed {
		return errors.New("forward: tcp_custom adapter is closed")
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

// Close closes the connection and stops the downlink loop. It is idempotent
// and does not wait indefinitely for a handler that refuses to return.
func (a *tcpCustomAdapter) Close() error {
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

func (a *tcpCustomAdapter) ensureConn(ctx context.Context) (net.Conn, error) {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return nil, errors.New("forward: tcp_custom adapter is closed")
	}
	if a.conn != nil {
		conn := a.conn
		a.mu.Unlock()
		return conn, nil
	}
	a.mu.Unlock()

	dialer := net.Dialer{Timeout: a.connectTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", a.address)
	if err != nil {
		return nil, fmt.Errorf("forward: tcp_custom connect %s: %w", a.address, err)
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		_ = conn.Close()
		return nil, errors.New("forward: tcp_custom adapter is closed")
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

// write writes the whole payload, handling short writes.
func (a *tcpCustomAdapter) write(ctx context.Context, conn net.Conn, payload []byte) error {
	deadline := time.Now().Add(a.connectTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	defer conn.SetWriteDeadline(time.Time{})
	return customWriteAll(conn, payload)
}

// waitAck reads until one configured expectation matches. Frames that are not
// part of the acknowledgement are handed to the control handler and reading
// continues.
func (a *tcpCustomAdapter) waitAck(ctx context.Context, conn net.Conn) error {
	timeout := a.matcher.timeout
	deadline := time.Now().Add(timeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	if err := conn.SetReadDeadline(deadline); err != nil {
		return fmt.Errorf("forward: tcp_custom set ack deadline: %w", err)
	}
	stop := context.AfterFunc(ctx, func() {
		_ = conn.SetReadDeadline(time.Now())
	})
	defer stop()
	defer conn.SetReadDeadline(time.Time{})

	buffer := make([]byte, customReadBuffer)
	pending := make([]byte, 0, customReadBuffer)
	for {
		n, err := conn.Read(buffer)
		if n > 0 {
			pending = append(pending, buffer[:n]...)
			if a.matcher.matches(pending) {
				return nil
			}
			if !a.matcher.couldExtend(pending) {
				frame := bytes.Clone(pending)
				pending = pending[:0]
				a.dispatch(a.ctx, conn, frame)
			}
		}
		if err != nil {
			return fmt.Errorf("forward: tcp_custom ack not matched within %s: %w", timeout, err)
		}
	}
}

// startDownlink lazily starts the background read loop for a connection. It
// only applies to ack_mode "none"; match mode reads inside Send.
func (a *tcpCustomAdapter) startDownlink(conn net.Conn) {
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

func (a *tcpCustomAdapter) readDownlink(conn net.Conn) {
	defer a.loops.Done()
	defer a.invalidate(conn)
	buffer := make([]byte, customReadBuffer)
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

// dispatch hands one raw downlink frame to the registered handler and writes
// the returned acknowledgement bytes back to the peer.
func (a *tcpCustomAdapter) dispatch(ctx context.Context, conn net.Conn, raw []byte) {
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

func (a *tcpCustomAdapter) handlerSnapshot() ControlHandler {
	a.handlerMu.RLock()
	defer a.handlerMu.RUnlock()
	return a.handler
}

// invalidate drops conn when it is still the active connection.
func (a *tcpCustomAdapter) invalidate(conn net.Conn) {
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

// customWriteAll writes payload fully, retrying short writes.
func customWriteAll(w io.Writer, payload []byte) error {
	for len(payload) > 0 {
		n, err := w.Write(payload)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		payload = payload[n:]
	}
	return nil
}

// customWaitGroupBounded waits for wg but never longer than timeout.
func customWaitGroupBounded(wg *sync.WaitGroup, timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
	}
}
