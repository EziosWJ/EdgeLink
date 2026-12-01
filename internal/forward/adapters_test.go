package forward

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
)

// ---------------------------------------------------------------------------
// Minimal MQTT 3.1.1 test broker (loopback only)
// ---------------------------------------------------------------------------

const (
	mqttPacketConnect    byte = 1
	mqttPacketConnack    byte = 2
	mqttPacketPublish    byte = 3
	mqttPacketPuback     byte = 4
	mqttPacketSubscribe  byte = 8
	mqttPacketSuback     byte = 9
	mqttPacketPingreq    byte = 12
	mqttPacketPingresp   byte = 13
	mqttPacketDisconnect byte = 14
)

type mqttTestPacket struct {
	typ     byte
	flags   byte
	payload []byte
}

func mqttEncodeRemainingLength(length int) []byte {
	var encoded []byte
	for {
		digit := byte(length % 128)
		length /= 128
		if length > 0 {
			digit |= 0x80
		}
		encoded = append(encoded, digit)
		if length == 0 {
			return encoded
		}
	}
}

func readMQTTPacket(reader io.Reader) (mqttTestPacket, error) {
	var header [1]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return mqttTestPacket{}, err
	}
	length := 0
	multiplier := 1
	for range 4 {
		var digit [1]byte
		if _, err := io.ReadFull(reader, digit[:]); err != nil {
			return mqttTestPacket{}, err
		}
		length += int(digit[0]&0x7f) * multiplier
		multiplier *= 128
		if digit[0]&0x80 == 0 {
			break
		}
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return mqttTestPacket{}, err
	}
	return mqttTestPacket{typ: header[0] >> 4, flags: header[0] & 0x0f, payload: payload}, nil
}

func mqttConnectClientID(body []byte) string {
	if len(body) < 2 {
		return ""
	}
	nameLength := int(binary.BigEndian.Uint16(body[:2]))
	offset := 2 + nameLength + 1 + 1 + 2 // name, level, flags, keepalive
	if offset+2 > len(body) {
		return ""
	}
	idLength := int(binary.BigEndian.Uint16(body[offset:]))
	offset += 2
	if offset+idLength > len(body) {
		return ""
	}
	return string(body[offset : offset+idLength])
}

func mqttSubscribePayload(body []byte) (uint16, []string) {
	if len(body) < 2 {
		return 0, nil
	}
	packetID := binary.BigEndian.Uint16(body[:2])
	offset := 2
	var topics []string
	for offset+2 <= len(body) {
		length := int(binary.BigEndian.Uint16(body[offset:]))
		offset += 2
		if offset+length > len(body) {
			break
		}
		topics = append(topics, string(body[offset:offset+length]))
		offset += length + 1 // topic filter plus requested QoS
	}
	return packetID, topics
}

func mqttPublishParts(flags byte, body []byte) (topic string, qos byte, packetID uint16, payload []byte, ok bool) {
	qos = (flags >> 1) & 0x03
	if len(body) < 2 {
		return "", 0, 0, nil, false
	}
	topicLength := int(binary.BigEndian.Uint16(body[:2]))
	offset := 2
	if offset+topicLength > len(body) {
		return "", 0, 0, nil, false
	}
	topic = string(body[offset : offset+topicLength])
	offset += topicLength
	if qos > 0 {
		if offset+2 > len(body) {
			return "", 0, 0, nil, false
		}
		packetID = binary.BigEndian.Uint16(body[offset:])
		offset += 2
	}
	return topic, qos, packetID, append([]byte(nil), body[offset:]...), true
}

type mqttTestPublish struct {
	Topic   string
	Payload []byte
	QoS     byte
}

type mqttTestConn struct {
	net.Conn
	writeMu sync.Mutex
	nextID  uint16
	subs    map[string]byte
}

func (c *mqttTestConn) writePacket(typ, flags byte, body []byte) error {
	packet := append([]byte{typ<<4 | flags}, mqttEncodeRemainingLength(len(body))...)
	packet = append(packet, body...)
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_, err := c.Conn.Write(packet)
	return err
}

func (c *mqttTestConn) publishQoS1(topic string, payload []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	c.nextID++
	if c.nextID == 0 {
		c.nextID = 1
	}
	body := make([]byte, 0, 2+len(topic)+2+len(payload))
	body = append(body, byte(len(topic)>>8), byte(len(topic)))
	body = append(body, topic...)
	body = append(body, byte(c.nextID>>8), byte(c.nextID))
	body = append(body, payload...)
	packet := append([]byte{mqttPacketPublish<<4 | 0x02}, mqttEncodeRemainingLength(len(body))...)
	packet = append(packet, body...)
	_, err := c.Conn.Write(packet)
	return err
}

// mqttTestBroker is a deliberately small, protocol-correct MQTT 3.1.1 broker
// for the adapter tests. It handles CONNECT/CONNACK, SUBSCRIBE/SUBACK,
// PUBLISH/PUBACK (both directions), PINGREQ/PINGRESP and DISCONNECT.
type mqttTestBroker struct {
	listener net.Listener
	wg       sync.WaitGroup

	mu            sync.Mutex
	conns         map[*mqttTestConn]struct{}
	subscriptions int
	publishes     []mqttTestPublish
	clientIDs     []string
	pubackDelay   time.Duration
	withhold      bool
	closed        bool
}

func newMQTTTestBroker(t *testing.T) *mqttTestBroker {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen on loopback: %v", err)
	}
	broker := &mqttTestBroker{listener: listener, conns: make(map[*mqttTestConn]struct{})}
	broker.wg.Add(1)
	go broker.acceptLoop()
	t.Cleanup(broker.close)
	return broker
}

func (b *mqttTestBroker) addr() string { return "tcp://" + b.listener.Addr().String() }

func (b *mqttTestBroker) acceptLoop() {
	defer b.wg.Done()
	for {
		conn, err := b.listener.Accept()
		if err != nil {
			return
		}
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			b.serve(conn)
		}()
	}
}

func (b *mqttTestBroker) serve(raw net.Conn) {
	conn := &mqttTestConn{Conn: raw, subs: make(map[string]byte)}
	b.mu.Lock()
	b.conns[conn] = struct{}{}
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		delete(b.conns, conn)
		b.mu.Unlock()
		_ = raw.Close()
	}()
	for {
		packet, err := readMQTTPacket(raw)
		if err != nil {
			return
		}
		switch packet.typ {
		case mqttPacketConnect:
			clientID := mqttConnectClientID(packet.payload)
			b.mu.Lock()
			b.clientIDs = append(b.clientIDs, clientID)
			b.mu.Unlock()
			_ = conn.writePacket(mqttPacketConnack, 0, []byte{0x00, 0x00})
		case mqttPacketSubscribe:
			packetID, topics := mqttSubscribePayload(packet.payload)
			b.mu.Lock()
			b.subscriptions++
			for _, topic := range topics {
				conn.subs[topic] = 1
			}
			b.mu.Unlock()
			body := []byte{byte(packetID >> 8), byte(packetID)}
			for range topics {
				body = append(body, 0x01)
			}
			_ = conn.writePacket(mqttPacketSuback, 0, body)
		case mqttPacketPublish:
			topic, qos, packetID, payload, ok := mqttPublishParts(packet.flags, packet.payload)
			if !ok {
				return
			}
			b.mu.Lock()
			b.publishes = append(b.publishes, mqttTestPublish{Topic: topic, Payload: payload, QoS: qos})
			delay, withhold := b.pubackDelay, b.withhold
			b.mu.Unlock()
			if qos == 1 {
				if delay > 0 {
					time.Sleep(delay)
				}
				if !withhold {
					_ = conn.writePacket(mqttPacketPuback, 0, []byte{byte(packetID >> 8), byte(packetID)})
				}
			}
		case mqttPacketPingreq:
			_ = conn.writePacket(mqttPacketPingresp, 0, nil)
		case mqttPacketDisconnect:
			return
		}
	}
}

func (b *mqttTestBroker) setPubackDelay(delay time.Duration) {
	b.mu.Lock()
	b.pubackDelay = delay
	b.mu.Unlock()
}

func (b *mqttTestBroker) setWithholdPuback(withhold bool) {
	b.mu.Lock()
	b.withhold = withhold
	b.mu.Unlock()
}

func (b *mqttTestBroker) publishDownlink(topic string, payload []byte) error {
	b.mu.Lock()
	targets := make([]*mqttTestConn, 0, len(b.conns))
	for conn := range b.conns {
		if _, ok := conn.subs[topic]; ok {
			targets = append(targets, conn)
		}
	}
	b.mu.Unlock()
	if len(targets) == 0 {
		return fmt.Errorf("mqtt test broker: no subscriber for %q", topic)
	}
	var firstErr error
	for _, conn := range targets {
		if err := conn.publishQoS1(topic, payload); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (b *mqttTestBroker) dropConnections() {
	b.mu.Lock()
	conns := make([]*mqttTestConn, 0, len(b.conns))
	for conn := range b.conns {
		conns = append(conns, conn)
	}
	b.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (b *mqttTestBroker) subscriptionCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.subscriptions
}

func (b *mqttTestBroker) clientIDCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.clientIDs)
}

func (b *mqttTestBroker) activeConnCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.conns)
}

func (b *mqttTestBroker) publishesFor(topic string) []mqttTestPublish {
	b.mu.Lock()
	defer b.mu.Unlock()
	var matches []mqttTestPublish
	for _, publish := range b.publishes {
		if publish.Topic == topic {
			matches = append(matches, mqttTestPublish{
				Topic: publish.Topic, Payload: bytes.Clone(publish.Payload), QoS: publish.QoS,
			})
		}
	}
	return matches
}

func (b *mqttTestBroker) close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	conns := make([]*mqttTestConn, 0, len(b.conns))
	for conn := range b.conns {
		conns = append(conns, conn)
	}
	b.mu.Unlock()
	_ = b.listener.Close()
	for _, conn := range conns {
		_ = conn.Close()
	}
	b.wg.Wait()
}

// ---------------------------------------------------------------------------
// MQTT adapter tests
// ---------------------------------------------------------------------------

func mqttAdapterTarget(broker string, mutate func(*config.MQTT)) config.ForwardTarget {
	cfg := &config.MQTT{Broker: broker, Topic: "edgelink/test/telemetry", QoS: 1}
	if mutate != nil {
		mutate(cfg)
	}
	return config.ForwardTarget{ID: "fwd_mqtt_test", Name: "mqtt test", Enabled: true, Type: "mqtt", MQTT: cfg}
}

func controlReceiver(t *testing.T, adapter Adapter) ControlReceiver {
	t.Helper()
	receiver, ok := adapter.(ControlReceiver)
	if !ok {
		t.Fatalf("adapter %T does not implement ControlReceiver", adapter)
	}
	return receiver
}

func TestMQTTAdapterSendWaitsForPubACK(t *testing.T) {
	broker := newMQTTTestBroker(t)
	broker.setPubackDelay(150 * time.Millisecond)
	adapter, err := newMQTTAdapter(mqttAdapterTarget(broker.addr(), nil))
	if err != nil {
		t.Fatalf("new mqtt adapter: %v", err)
	}
	t.Cleanup(func() { _ = adapter.Close() })

	payload := []byte(`{"msg_id":"m1","points":[]}`)
	start := time.Now()
	if err := adapter.Send(context.Background(), Message{MsgID: "m1", Payload: payload}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 150*time.Millisecond {
		t.Fatalf("send returned after %s, before the broker sent PUBACK", elapsed)
	}
	waitFor(t, 2*time.Second, "telemetry publish recorded", func() bool {
		for _, publish := range broker.publishesFor("edgelink/test/telemetry") {
			if publish.QoS == 1 && bytes.Equal(publish.Payload, payload) {
				return true
			}
		}
		return false
	})
}

func TestMQTTAdapterSendTimesOutWithoutPubACK(t *testing.T) {
	broker := newMQTTTestBroker(t)
	broker.setWithholdPuback(true)
	adapter, err := newMQTTAdapter(mqttAdapterTarget(broker.addr(), nil))
	if err != nil {
		t.Fatalf("new mqtt adapter: %v", err)
	}
	t.Cleanup(func() { _ = adapter.Close() })

	payload := []byte(`{"msg_id":"m2"}`)
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = adapter.Send(ctx, Message{MsgID: "m2", Payload: payload})
	if err == nil {
		t.Fatal("send succeeded without a PUBACK")
	}
	if IsPermanent(err) {
		t.Fatalf("missing PUBACK must be retryable, got permanent: %v", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected a deadline error, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("send took %s to time out", elapsed)
	}
	waitFor(t, 2*time.Second, "publish recorded even though unacked", func() bool {
		return len(broker.publishesFor("edgelink/test/telemetry")) > 0
	})
}

func TestMQTTAdapterDownlinkControlAndPanicIsolation(t *testing.T) {
	broker := newMQTTTestBroker(t)
	adapter, err := newMQTTAdapter(mqttAdapterTarget(broker.addr(), func(cfg *config.MQTT) {
		cfg.ClientID = "edgelink-downlink-test"
		cfg.ControlSubTopic = "edgelink/test/control/req"
		cfg.ControlAckTopic = "edgelink/test/control/ack"
	}))
	if err != nil {
		t.Fatalf("new mqtt adapter: %v", err)
	}
	t.Cleanup(func() { _ = adapter.Close() })

	if err := adapter.Send(context.Background(), Message{MsgID: "m1", Payload: []byte(`{}`)}); err != nil {
		t.Fatalf("initial send: %v", err)
	}

	var calls atomic.Int32
	received := make(chan []byte, 4)
	ackPayload := []byte(`{"status":"accepted","exec_id":"exec_1"}`)
	handler := func(_ context.Context, raw []byte) ([]byte, error) {
		if calls.Add(1) == 1 {
			panic("control handler exploded")
		}
		received <- bytes.Clone(raw)
		return ackPayload, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = controlReceiver(t, adapter).ReceiveControl(ctx, handler) }()

	waitFor(t, 5*time.Second, "control subscription", func() bool {
		return broker.subscriptionCount() >= 1
	})

	frame := []byte(`{"device_id":"dev_1","control_template_id":"ctrl_trip","params":{"target_state":1},"idempotency_key":"idem-1"}`)
	if err := broker.publishDownlink("edgelink/test/control/req", frame); err != nil {
		t.Fatalf("publish first downlink: %v", err)
	}
	if err := broker.publishDownlink("edgelink/test/control/req", frame); err != nil {
		t.Fatalf("publish second downlink: %v", err)
	}

	select {
	case got := <-received:
		if !bytes.Equal(got, frame) {
			t.Fatalf("handler received %s, want %s", got, frame)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("control handler did not receive the downlink frame")
	}
	waitFor(t, 5*time.Second, "control ack published", func() bool {
		for _, publish := range broker.publishesFor("edgelink/test/control/ack") {
			if publish.QoS == 1 && bytes.Equal(publish.Payload, ackPayload) {
				return true
			}
		}
		return false
	})
	if calls.Load() < 2 {
		t.Fatalf("handler calls = %d, want at least 2; panic likely killed the dispatcher", calls.Load())
	}
}

func TestMQTTAdapterReconnectResubscribesControl(t *testing.T) {
	broker := newMQTTTestBroker(t)
	adapter, err := newMQTTAdapter(mqttAdapterTarget(broker.addr(), func(cfg *config.MQTT) {
		cfg.ClientID = "edgelink-reconnect-test"
		cfg.ControlSubTopic = "edgelink/test/control/req"
		cfg.ControlAckTopic = "edgelink/test/control/ack"
	}))
	if err != nil {
		t.Fatalf("new mqtt adapter: %v", err)
	}
	t.Cleanup(func() { _ = adapter.Close() })

	if err := adapter.Send(context.Background(), Message{MsgID: "m1", Payload: []byte(`{}`)}); err != nil {
		t.Fatalf("initial send: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		_ = controlReceiver(t, adapter).ReceiveControl(ctx, func(context.Context, []byte) ([]byte, error) {
			return []byte(`{"status":"accepted"}`), nil
		})
	}()
	waitFor(t, 5*time.Second, "initial control subscription", func() bool {
		return broker.subscriptionCount() >= 1
	})

	connectionsBefore := broker.clientIDCount()
	subscriptionsBefore := broker.subscriptionCount()
	broker.dropConnections()

	waitFor(t, 15*time.Second, "reconnect and resubscribe", func() bool {
		return broker.clientIDCount() > connectionsBefore && broker.subscriptionCount() > subscriptionsBefore
	})
	waitFor(t, 5*time.Second, "reconnected connection active", func() bool {
		return broker.activeConnCount() >= 1
	})

	frame := []byte(`{"device_id":"dev_2","control_template_id":"ctrl_reset"}`)
	if err := broker.publishDownlink("edgelink/test/control/req", frame); err != nil {
		t.Fatalf("publish downlink after reconnect: %v", err)
	}
	waitFor(t, 5*time.Second, "downlink after reconnect", func() bool {
		for _, publish := range broker.publishesFor("edgelink/test/control/ack") {
			if bytes.Equal(publish.Payload, []byte(`{"status":"accepted"}`)) {
				return true
			}
		}
		return false
	})
}

func TestMQTTAdapterConstructionDefaults(t *testing.T) {
	target := mqttAdapterTarget("127.0.0.1:1883", func(cfg *config.MQTT) {
		cfg.QoS = 0
	})
	first, err := newMQTTAdapter(target)
	if err != nil {
		t.Fatalf("new mqtt adapter: %v", err)
	}
	defer first.Close()
	second, err := newMQTTAdapter(target)
	if err != nil {
		t.Fatalf("new mqtt adapter: %v", err)
	}
	defer second.Close()
	firstAdapter := first.(*mqttAdapter)
	secondAdapter := second.(*mqttAdapter)
	if firstAdapter.clientID == "" {
		t.Fatal("generated client_id is empty")
	}
	if firstAdapter.clientID != secondAdapter.clientID {
		t.Fatalf("generated client_id is not stable: %q vs %q", firstAdapter.clientID, secondAdapter.clientID)
	}
	if len(firstAdapter.clientID) > 23 {
		t.Fatalf("generated client_id %q exceeds 23 characters", firstAdapter.clientID)
	}
	if firstAdapter.qos != 0 {
		t.Fatalf("qos = %d, want 0", firstAdapter.qos)
	}
}

// ---------------------------------------------------------------------------
// HTTP adapter tests
// ---------------------------------------------------------------------------

func TestHTTPAdapterSuccessHeadersAndBody(t *testing.T) {
	type observed struct {
		method      string
		contentType string
		header      string
		body        []byte
	}
	seen := make(chan observed, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seen <- observed{
			method: r.Method, contentType: r.Header.Get("Content-Type"),
			header: r.Header.Get("X-Auth-Token"), body: body,
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer server.Close()

	adapter, err := newHTTPAdapter(config.ForwardTarget{ID: "fwd_http_test", Type: "http", HTTP: &config.HTTP{
		URL: server.URL, Headers: map[string]string{"X-Auth-Token": "secret"}, TimeoutMS: 5000,
	}})
	if err != nil {
		t.Fatalf("new http adapter: %v", err)
	}
	defer adapter.Close()

	payload := []byte(`{"msg_id":"http-1","points":[]}`)
	if err := adapter.Send(context.Background(), Message{MsgID: "http-1", Payload: payload}); err != nil {
		t.Fatalf("send: %v", err)
	}
	select {
	case got := <-seen:
		if got.method != http.MethodPost {
			t.Fatalf("method = %q, want POST", got.method)
		}
		if got.contentType != "application/json" {
			t.Fatalf("content type = %q, want application/json", got.contentType)
		}
		if got.header != "secret" {
			t.Fatalf("X-Auth-Token = %q, want secret", got.header)
		}
		if !bytes.Equal(got.body, payload) {
			t.Fatalf("body = %s, want %s", got.body, payload)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server did not observe the request")
	}
}

func TestHTTPAdapterNoContentIsAcknowledged(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	adapter, err := newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{URL: server.URL, TimeoutMS: 2000}})
	if err != nil {
		t.Fatalf("new http adapter: %v", err)
	}
	defer adapter.Close()
	if err := adapter.Send(context.Background(), Message{MsgID: "204", Payload: []byte(`{}`)}); err != nil {
		t.Fatalf("204 response must acknowledge the send: %v", err)
	}
}

func TestHTTPAdapterStatusClassification(t *testing.T) {
	tests := []struct {
		name      string
		status    int
		permanent bool
	}{
		{name: "bad request", status: http.StatusBadRequest, permanent: true},
		{name: "unauthorized", status: http.StatusUnauthorized, permanent: true},
		{name: "request timeout", status: http.StatusRequestTimeout},
		{name: "too many requests", status: http.StatusTooManyRequests},
		{name: "internal error", status: http.StatusInternalServerError},
		{name: "service unavailable", status: http.StatusServiceUnavailable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, "test status")
			}))
			defer server.Close()
			adapter, err := newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{URL: server.URL, TimeoutMS: 2000}})
			if err != nil {
				t.Fatalf("new http adapter: %v", err)
			}
			defer adapter.Close()
			err = adapter.Send(context.Background(), Message{MsgID: "status", Payload: []byte(`{}`)})
			if err == nil {
				t.Fatalf("status %d must not be acknowledged", test.status)
			}
			if got := IsPermanent(err); got != test.permanent {
				t.Fatalf("status %d permanent = %v, want %v (error: %v)", test.status, got, test.permanent, err)
			}
		})
	}
}

func TestHTTPAdapterTimeoutIsRetryable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(250 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	adapter, err := newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{URL: server.URL, TimeoutMS: 50}})
	if err != nil {
		t.Fatalf("new http adapter: %v", err)
	}
	defer adapter.Close()
	start := time.Now()
	err = adapter.Send(context.Background(), Message{MsgID: "timeout", Payload: []byte(`{}`)})
	if err == nil {
		t.Fatal("request should time out")
	}
	if IsPermanent(err) {
		t.Fatalf("timeout must be retryable, got permanent: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("send took %s to time out", elapsed)
	}
}

func TestHTTPAdapterResponseControlsInvokeHandler(t *testing.T) {
	responseBody := `{"controls":[
		{"device_id":"dev_1","control_template_id":"ctrl_trip","params":{"target_state":1},"idempotency_key":"idem-1"},
		{"device_id":"dev_1","control_template_id":"ctrl_reset","params":{},"idempotency_key":"idem-2"}
	]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, responseBody)
	}))
	defer server.Close()

	adapter, err := newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{URL: server.URL, TimeoutMS: 2000}})
	if err != nil {
		t.Fatalf("new http adapter: %v", err)
	}
	defer adapter.Close()

	received := make(chan []byte, 4)
	handler := func(_ context.Context, raw []byte) ([]byte, error) {
		received <- bytes.Clone(raw)
		return []byte(`{"ignored":true}`), nil
	}
	if err := controlReceiver(t, adapter).ReceiveControl(context.Background(), handler); err != nil {
		t.Fatalf("receive control: %v", err)
	}
	if err := adapter.Send(context.Background(), Message{MsgID: "controls", Payload: []byte(`{}`)}); err != nil {
		t.Fatalf("send: %v", err)
	}

	var first []byte
	select {
	case first = <-received:
	case <-time.After(5 * time.Second):
		t.Fatal("control handler was not invoked")
	}
	var decoded struct {
		DeviceID          string          `json:"device_id"`
		ControlTemplateID string          `json:"control_template_id"`
		Params            json.RawMessage `json:"params"`
		IdempotencyKey    string          `json:"idempotency_key"`
	}
	if err := json.Unmarshal(first, &decoded); err != nil {
		t.Fatalf("handler received invalid control JSON %s: %v", first, err)
	}
	if decoded.DeviceID != "dev_1" || decoded.ControlTemplateID != "ctrl_trip" ||
		decoded.IdempotencyKey != "idem-1" || !bytes.Equal(decoded.Params, []byte(`{"target_state":1}`)) {
		t.Fatalf("unexpected control item: %+v", decoded)
	}
	select {
	case second := <-received:
		var decodedSecond struct {
			ControlTemplateID string `json:"control_template_id"`
		}
		if err := json.Unmarshal(second, &decodedSecond); err != nil {
			t.Fatalf("second control item invalid: %v", err)
		}
		if decodedSecond.ControlTemplateID != "ctrl_reset" {
			t.Fatalf("second control template = %q, want ctrl_reset", decodedSecond.ControlTemplateID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second control handler invocation missing")
	}
}

func TestHTTPAdapterReceiveControlRejectsNilHandler(t *testing.T) {
	adapter, err := newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{URL: "http://127.0.0.1:1"}})
	if err != nil {
		t.Fatalf("new http adapter: %v", err)
	}
	defer adapter.Close()
	if err := controlReceiver(t, adapter).ReceiveControl(context.Background(), nil); err == nil {
		t.Fatal("nil control handler must be rejected")
	}
}

// ---------------------------------------------------------------------------
// Constructor validation and registration
// ---------------------------------------------------------------------------

func TestAdapterConstructorsRejectInvalidConfig(t *testing.T) {
	tests := []struct {
		name    string
		factory func() (Adapter, error)
	}{
		{name: "mqtt nil config", factory: func() (Adapter, error) {
			return newMQTTAdapter(config.ForwardTarget{Type: "mqtt"})
		}},
		{name: "mqtt empty broker", factory: func() (Adapter, error) {
			return newMQTTAdapter(config.ForwardTarget{MQTT: &config.MQTT{Topic: "t"}})
		}},
		{name: "mqtt invalid broker scheme", factory: func() (Adapter, error) {
			return newMQTTAdapter(config.ForwardTarget{MQTT: &config.MQTT{Broker: "ftp://127.0.0.1:1883", Topic: "t"}})
		}},
		{name: "mqtt broker without host", factory: func() (Adapter, error) {
			return newMQTTAdapter(config.ForwardTarget{MQTT: &config.MQTT{Broker: "tcp://", Topic: "t"}})
		}},
		{name: "mqtt empty topic", factory: func() (Adapter, error) {
			return newMQTTAdapter(config.ForwardTarget{MQTT: &config.MQTT{Broker: "tcp://127.0.0.1:1883"}})
		}},
		{name: "mqtt qos above range", factory: func() (Adapter, error) {
			return newMQTTAdapter(config.ForwardTarget{MQTT: &config.MQTT{Broker: "tcp://127.0.0.1:1883", Topic: "t", QoS: 3}})
		}},
		{name: "mqtt negative qos", factory: func() (Adapter, error) {
			return newMQTTAdapter(config.ForwardTarget{MQTT: &config.MQTT{Broker: "tcp://127.0.0.1:1883", Topic: "t", QoS: -1}})
		}},
		{name: "http nil config", factory: func() (Adapter, error) {
			return newHTTPAdapter(config.ForwardTarget{Type: "http"})
		}},
		{name: "http empty url", factory: func() (Adapter, error) {
			return newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{}})
		}},
		{name: "http relative url", factory: func() (Adapter, error) {
			return newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{URL: "/ingest"}})
		}},
		{name: "http unsupported scheme", factory: func() (Adapter, error) {
			return newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{URL: "ftp://127.0.0.1/ingest"}})
		}},
		{name: "http url without host", factory: func() (Adapter, error) {
			return newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{URL: "http://"}})
		}},
		{name: "http unsupported method", factory: func() (Adapter, error) {
			return newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{URL: "http://127.0.0.1:1", Method: "CONNECT"}})
		}},
		{name: "http negative timeout", factory: func() (Adapter, error) {
			return newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{URL: "http://127.0.0.1:1", TimeoutMS: -1}})
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			adapter, err := test.factory()
			if err == nil {
				if adapter != nil {
					_ = adapter.Close()
				}
				t.Fatal("constructor accepted invalid configuration")
			}
		})
	}
}

func TestHTTPAdapterConstructionDefaults(t *testing.T) {
	adapter, err := newHTTPAdapter(config.ForwardTarget{HTTP: &config.HTTP{URL: "http://127.0.0.1:1"}})
	if err != nil {
		t.Fatalf("new http adapter: %v", err)
	}
	defer adapter.Close()
	httpAdapter := adapter.(*httpAdapter)
	if httpAdapter.method != http.MethodPost {
		t.Fatalf("default method = %q, want POST", httpAdapter.method)
	}
	if httpAdapter.client.Timeout != 10*time.Second {
		t.Fatalf("default timeout = %s, want 10s", httpAdapter.client.Timeout)
	}
}

func TestAdaptersRegisterByKind(t *testing.T) {
	httpForward, err := NewAdapter(config.ForwardTarget{
		ID: "fwd_http_reg", Type: "http", HTTP: &config.HTTP{URL: "http://127.0.0.1:1"},
	})
	if err != nil {
		t.Fatalf("NewAdapter(http): %v", err)
	}
	if _, ok := httpForward.(*httpAdapter); !ok {
		t.Fatalf("NewAdapter(http) returned %T", httpForward)
	}
	if err := httpForward.Close(); err != nil {
		t.Fatalf("close http adapter: %v", err)
	}

	mqttForward, err := NewAdapter(config.ForwardTarget{
		ID: "fwd_mqtt_reg", Type: "mqtt",
		MQTT: &config.MQTT{Broker: "tcp://127.0.0.1:1883", Topic: "test", QoS: 1},
	})
	if err != nil {
		t.Fatalf("NewAdapter(mqtt): %v", err)
	}
	if _, ok := mqttForward.(*mqttAdapter); !ok {
		t.Fatalf("NewAdapter(mqtt) returned %T", mqttForward)
	}
	if err := mqttForward.Close(); err != nil {
		t.Fatalf("close mqtt adapter: %v", err)
	}
}
