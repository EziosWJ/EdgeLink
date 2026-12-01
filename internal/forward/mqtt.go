package forward

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/EziosWJ/EdgeLink/internal/config"
)

const (
	mqttSendTimeout      = 5 * time.Second
	mqttConnectTimeout   = 5 * time.Second
	mqttConnectRetry     = time.Second
	mqttMaxReconnect     = 5 * time.Second
	mqttKeepAlive        = 30 * time.Second
	mqttPingTimeout      = 5 * time.Second
	mqttCloseUnsubscribe = 250 * time.Millisecond
	mqttCloseQuiesce     = 100
)

func init() {
	RegisterAdapter("mqtt", newMQTTAdapter)
}

// mqttAdapter publishes outbound payloads and receives downlink control frames
// over one MQTT connection. A nil Send result means paho acknowledged the
// publish (PUBACK for QoS 1). For QoS 0 the token only proves the packet was
// handed to the client; the contract explicitly treats QoS 0 as best effort
// with no reliable acknowledgement.
type mqttAdapter struct {
	clientID  string
	topic     string
	qos       byte
	subTopic  string
	ackTopic  string
	sendWait  time.Duration
	client    mqtt.Client
	connMu    sync.Mutex
	handlerMu sync.RWMutex
	handler   ControlHandler
	handleCtx context.Context

	downlinkMu   sync.Mutex
	pending      [][]byte
	downlinkWake chan struct{}
	downlinkDone chan struct{}
	downlinkGone chan struct{}
	closeOnce    sync.Once
}

func newMQTTAdapter(target config.ForwardTarget) (Adapter, error) {
	cfg := target.MQTT
	if cfg == nil {
		return nil, errors.New("forward: mqtt configuration is required")
	}
	broker := strings.TrimSpace(cfg.Broker)
	if broker == "" {
		return nil, errors.New("forward: mqtt broker is required")
	}
	if err := validateMQTTBroker(broker); err != nil {
		return nil, err
	}
	topic := strings.TrimSpace(cfg.Topic)
	if topic == "" {
		return nil, errors.New("forward: mqtt topic is required")
	}
	if cfg.QoS < 0 || cfg.QoS > 2 {
		return nil, fmt.Errorf("forward: mqtt qos must be 0, 1 or 2, got %d", cfg.QoS)
	}
	clientID := strings.TrimSpace(cfg.ClientID)
	if clientID == "" {
		clientID = generatedMQTTClientID(target)
	}

	adapter := &mqttAdapter{
		clientID: clientID, topic: topic, qos: byte(cfg.QoS),
		subTopic: strings.TrimSpace(cfg.ControlSubTopic), ackTopic: strings.TrimSpace(cfg.ControlAckTopic),
		sendWait: mqttSendTimeout, downlinkWake: make(chan struct{}, 1),
		downlinkDone: make(chan struct{}), downlinkGone: make(chan struct{}),
	}
	options := mqtt.NewClientOptions()
	options.AddBroker(broker)
	options.SetClientID(clientID)
	options.SetUsername(cfg.Username)
	options.SetPassword(cfg.Password)
	options.SetCleanSession(false)
	options.SetAutoReconnect(true)
	options.SetConnectRetry(true)
	options.SetConnectRetryInterval(mqttConnectRetry)
	options.SetMaxReconnectInterval(mqttMaxReconnect)
	options.SetKeepAlive(mqttKeepAlive)
	options.SetPingTimeout(mqttPingTimeout)
	options.SetConnectTimeout(mqttConnectTimeout)
	options.SetOnConnectHandler(adapter.onConnect)
	adapter.client = mqtt.NewClient(options)
	go adapter.dispatchDownlink()
	return adapter, nil
}

// validateMQTTBroker accepts the schemes paho understands, plus a bare
// host:port which paho normalizes to tcp://.
func validateMQTTBroker(raw string) error {
	broker := raw
	if !strings.Contains(broker, "://") {
		broker = "tcp://" + broker
	}
	parsed, err := url.Parse(broker)
	if err != nil {
		return fmt.Errorf("forward: invalid mqtt broker %q: %w", raw, err)
	}
	switch parsed.Scheme {
	case "tcp", "mqtt", "ssl", "tls", "mqtts", "mqtt+ssl", "tcps", "ws", "wss":
		if parsed.Host == "" {
			return fmt.Errorf("forward: mqtt broker %q has no host", raw)
		}
	case "unix":
		if parsed.Host == "" && parsed.Path == "" {
			return fmt.Errorf("forward: mqtt broker %q has no socket path", raw)
		}
	default:
		return fmt.Errorf("forward: unsupported mqtt broker scheme %q", parsed.Scheme)
	}
	return nil
}

// generatedMQTTClientID derives a stable identifier from the target identity
// so reconnects and restarts reuse the same MQTT session.
func generatedMQTTClientID(target config.ForwardTarget) string {
	seed := target.ID + "\x00" + target.MQTT.Broker + "\x00" + target.MQTT.Topic
	sum := sha256.Sum256([]byte(seed))
	return "edgelink-" + hex.EncodeToString(sum[:6])
}

// onConnect re-subscribes the control topic after every (re)connect. paho
// invokes it for the initial connection and for each automatic reconnect.
func (a *mqttAdapter) onConnect(mqtt.Client) {
	a.subscribeControl()
}

func (a *mqttAdapter) subscribeControl() {
	if a.subTopic == "" || a.client == nil {
		return
	}
	token := a.client.Subscribe(a.subTopic, 1, a.handleMessage)
	// While disconnected the token carries ErrNotConnected immediately; when
	// connected we give broker just enough time to acknowledge, but never let
	// a slow SUBACK stall the paho connect callback or shutdown.
	token.WaitTimeout(250 * time.Millisecond)
}

// handleMessage queues a downlink frame and returns immediately because paho
// callbacks with Order=true must not block. The dispatcher invokes the
// registered ControlHandler.
func (a *mqttAdapter) handleMessage(_ mqtt.Client, message mqtt.Message) {
	payload := make([]byte, len(message.Payload()))
	copy(payload, message.Payload())
	a.downlinkMu.Lock()
	a.pending = append(a.pending, payload)
	a.downlinkMu.Unlock()
	a.wakeDownlink()
}

func (a *mqttAdapter) wakeDownlink() {
	select {
	case a.downlinkWake <- struct{}{}:
	default:
	}
}

func (a *mqttAdapter) dispatchDownlink() {
	defer close(a.downlinkGone)
	for {
		select {
		case <-a.downlinkDone:
			return
		case <-a.downlinkWake:
		}
		for {
			a.downlinkMu.Lock()
			if len(a.pending) == 0 {
				a.downlinkMu.Unlock()
				break
			}
			handler, ctx := a.controlHandler()
			if handler == nil {
				a.downlinkMu.Unlock()
				break
			}
			payload := a.pending[0]
			a.pending = a.pending[1:]
			a.downlinkMu.Unlock()
			a.processDownlink(ctx, handler, payload)
		}
	}
}

func (a *mqttAdapter) controlHandler() (ControlHandler, context.Context) {
	a.handlerMu.RLock()
	defer a.handlerMu.RUnlock()
	return a.handler, a.handleCtx
}

// processDownlink runs the handler with panic containment so a malformed
// control frame can never tear down the MQTT adapter.
func (a *mqttAdapter) processDownlink(ctx context.Context, handler ControlHandler, payload []byte) {
	if ctx == nil {
		ctx = context.Background()
	}
	var ack []byte
	var handlerErr error
	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				slog.Default().Error("forward: mqtt control handler panicked", "panic", recovered)
			}
		}()
		ack, handlerErr = handler(ctx, payload)
	}()
	if handlerErr != nil {
		slog.Default().Warn("forward: mqtt control handler failed", "error", handlerErr)
		return
	}
	if len(ack) == 0 || a.ackTopic == "" {
		return
	}
	token := a.client.Publish(a.ackTopic, 1, false, ack)
	token.WaitTimeout(a.sendWait)
}

// Send lazily connects the client and waits for paho to confirm the publish.
// Only a nil paho token error returns nil; a QoS 1 publish has then been
// acknowledged with PUBACK. A QoS 0 publish returns nil once paho accepted
// the packet, which is best effort and not a delivery guarantee.
func (a *mqttAdapter) Send(ctx context.Context, msg Message) error {
	if err := a.ensureConnected(ctx); err != nil {
		return err
	}
	token := a.client.Publish(a.topic, a.qos, false, msg.Payload)
	return a.waitToken(ctx, token, "publish")
}

func (a *mqttAdapter) ensureConnected(ctx context.Context) error {
	if a.client.IsConnected() {
		return nil
	}
	a.connMu.Lock()
	defer a.connMu.Unlock()
	if a.client.IsConnected() {
		return nil
	}
	token := a.client.Connect()
	return a.waitToken(ctx, token, "connect")
}

// waitToken waits for a paho token until it completes, the context is done,
// or the configured default wait elapses. The context deadline wins when it
// is set; otherwise a 5 second default bounds the wait.
func (a *mqttAdapter) waitToken(ctx context.Context, token mqtt.Token, operation string) error {
	wait := a.sendWait
	fromDeadline := false
	if deadline, ok := ctx.Deadline(); ok {
		wait = time.Until(deadline)
		fromDeadline = true
	}
	if wait <= 0 {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("forward: mqtt %s: %w", operation, err)
		}
		return fmt.Errorf("forward: mqtt %s: deadline exceeded", operation)
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-token.Done():
		if err := token.Error(); err != nil {
			return fmt.Errorf("forward: mqtt %s: %w", operation, err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("forward: mqtt %s: %w", operation, ctx.Err())
	case <-timer.C:
		if fromDeadline {
			return fmt.Errorf("forward: mqtt %s: %w", operation, context.DeadlineExceeded)
		}
		return fmt.Errorf("forward: mqtt %s: acknowledgement timed out after %s", operation, wait)
	}
}

// ReceiveControl registers the downlink handler and blocks until ctx ends.
// The control subscription itself is (re)established on every connect, so a
// handler registered before or after the first connection both work.
func (a *mqttAdapter) ReceiveControl(ctx context.Context, handler ControlHandler) error {
	if handler == nil {
		return errors.New("forward: mqtt control handler is required")
	}
	if a.subTopic == "" {
		return errors.New("forward: mqtt control_sub_topic is required for downlink control")
	}
	a.handlerMu.Lock()
	a.handler, a.handleCtx = handler, ctx
	a.handlerMu.Unlock()
	a.wakeDownlink()
	a.subscribeControl()
	<-ctx.Done()
	return nil
}

// Close stops the downlink dispatcher, unsubscribes the control topic and
// disconnects. It is idempotent and every network step has a short bound.
func (a *mqttAdapter) Close() error {
	a.closeOnce.Do(func() {
		close(a.downlinkDone)
		if a.subTopic != "" && a.client.IsConnected() {
			token := a.client.Unsubscribe(a.subTopic)
			token.WaitTimeout(mqttCloseUnsubscribe)
		}
		a.client.Disconnect(mqttCloseQuiesce)
	})
	select {
	case <-a.downlinkGone:
	case <-time.After(time.Second):
	}
	return nil
}
