package scheduler_test

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
	"github.com/EziosWJ/EdgeLink/internal/transport"
)

// autoConn answers every holding-register read with a fixed value.
type autoConn struct {
	open  bool
	value uint16
	out   []byte
}

func (c *autoConn) Mode() transport.Mode { return transport.ModeTCP }
func (c *autoConn) Open(context.Context) error {
	c.open = true
	return nil
}
func (c *autoConn) Close() error { c.open = false; return nil }
func (c *autoConn) IsOpen() bool { return c.open }
func (c *autoConn) FlushInput() error {
	c.out = nil
	return nil
}

func (c *autoConn) Write(_ context.Context, frame []byte, _ time.Duration) error {
	if len(frame) < 12 {
		return errors.New("short frame")
	}
	response := make([]byte, 11)
	copy(response[:2], frame[:2]) // transaction ID
	binary.BigEndian.PutUint16(response[4:6], 5)
	response[6] = frame[6]
	response[7] = frame[7]
	response[8] = 2
	binary.BigEndian.PutUint16(response[9:11], c.value)
	c.out = append(c.out, response...)
	return nil
}

func (c *autoConn) Read(buf []byte, _ time.Time) (int, error) {
	n := copy(buf, c.out)
	c.out = c.out[n:]
	return n, nil
}

func eventTask(id string) []scheduler.TaskConfig {
	return []scheduler.TaskConfig{{
		ID: "read", Enabled: true, Request: modbus.Request{
			SlaveID: 1, Function: modbus.FCReadHoldingRegisters, Quantity: 1,
		},
	}}
}

func TestReplaceAndRemoveChannelKeepOtherChannelsRunning(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := &autoConn{value: 11}, &autoConn{value: 22}
	m, err := scheduler.NewManager(ctx, []scheduler.ChannelConfig{
		{ID: "a", Conn: a, Devices: []scheduler.DeviceConfig{{ID: "dev-a", Tasks: eventTask("read")}}},
		{ID: "b", Conn: b, Devices: []scheduler.DeviceConfig{{ID: "dev-b", Tasks: eventTask("read")}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	time.Sleep(50 * time.Millisecond)
	if metrics, ok := m.ChannelStats("a"); !ok || !metrics.Connected {
		t.Fatalf("channel a not connected: %+v", metrics)
	}
	if metrics, ok := m.ChannelStats("b"); !ok || !metrics.Connected {
		t.Fatalf("channel b not connected: %+v", metrics)
	}

	replacement := &autoConn{value: 33}
	if err := m.ReplaceChannel(scheduler.ChannelConfig{
		ID: "b", Conn: replacement, Devices: []scheduler.DeviceConfig{{ID: "dev-b2", Tasks: eventTask("read")}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.DeviceHealth("dev-b"); ok {
		t.Fatal("replaced channel still maps its old device")
	}
	if _, ok := m.DeviceHealth("dev-b2"); !ok {
		t.Fatal("replacement device is not registered")
	}
	time.Sleep(50 * time.Millisecond)
	if metrics, ok := m.ChannelStats("a"); !ok || !metrics.Connected {
		t.Fatalf("unaffected channel a lost its connection: %+v", metrics)
	}
	if metrics, ok := m.ChannelStats("b"); !ok || !metrics.Connected {
		t.Fatalf("replacement channel b not connected: %+v", metrics)
	}
	if err := m.TriggerTask(ctx, "dev-a", "read"); err != nil {
		t.Fatalf("channel a trigger after replacement: %v", err)
	}
	if err := m.TriggerTask(ctx, "dev-b2", "read"); err != nil {
		t.Fatalf("replacement channel trigger: %v", err)
	}

	if err := m.RemoveChannel("a"); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.ChannelStats("a"); ok {
		t.Fatal("removed channel still reports statistics")
	}
	if err := m.TriggerTask(ctx, "dev-a", "read"); !errors.Is(err, scheduler.ErrUnknownTask) {
		t.Fatalf("trigger on removed channel = %v", err)
	}
	if err := m.RemoveChannel("a"); !errors.Is(err, scheduler.ErrUnknownChannel) {
		t.Fatalf("second remove = %v", err)
	}
}
