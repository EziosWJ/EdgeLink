package scheduler_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/diagnostics"

	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
	"github.com/EziosWJ/EdgeLink/internal/transport"
)

func TestLoopbackChannelsPollConcurrentlyAndIsolateOfflineDevice(t *testing.T) {
	addresses := startLoopbackSlaves(t)
	timing := scheduler.DefaultTiming()
	timing.InterTxGap = 5 * time.Millisecond
	timing.TransactionTimeout = 2 * time.Second
	timing.ReadRetries = 1
	timing.OfflineFailThreshold = 2
	timing.OfflineProbeInterval = time.Hour

	const tcp, rtuTCP, rtuUDP = transport.ModeTCP, transport.ModeRTUOverTCP, transport.ModeRTUOverUDP
	const offlineDevice = "unresponsive-meter"
	ring := diagnostics.NewRingBuffer(0)
	offline := make(chan modbus.TransactionResult, 4)
	polls := make(map[transport.Mode]chan modbus.TransactionResult)
	var configs []scheduler.ChannelConfig
	for _, mode := range []transport.Mode{tcp, rtuTCP, rtuUDP} {
		channelID := string(mode)
		polls[mode] = make(chan modbus.TransactionResult, 1)
		var conn transport.Conn
		if mode == rtuUDP {
			conn = transport.NewUDP(addresses[mode], true)
		} else {
			conn = transport.NewTCP(addresses[mode], mode, timing.TransactionTimeout)
		}
		cfg := scheduler.ChannelConfig{
			ID: channelID, Conn: conn, Timing: &timing, Diagnostics: ring,
			Devices: []scheduler.DeviceConfig{{
				ID: channelID + "-meter",
				Tasks: []scheduler.TaskConfig{{
					ID: "read", Enabled: true, Interval: time.Hour, Request: readRequest(1, 0), ResultCh: polls[mode],
				}},
			}},
		}
		if mode == tcp {
			cfg.Devices = append(cfg.Devices, scheduler.DeviceConfig{
				ID: offlineDevice,
				Tasks: []scheduler.TaskConfig{{
					ID: "read", Enabled: true, Request: readRequest(2, 0),
					Timeout: 90 * time.Millisecond, ResultCh: offline,
				}},
			})
		}
		configs = append(configs, cfg)
	}
	manager := start(t, configs...)
	ctx := context.Background()

	// The mock withholds each initial reply until all three requests arrive.
	for _, mode := range []transport.Mode{tcp, rtuTCP, rtuUDP} {
		got := await(t, polls[mode])
		tx, rx := "010300000001840a", "0103021234b533"
		if mode == tcp {
			tx, rx = "000000000006010300000001", "0000000000050103021234"
		}
		if got.Status() != modbus.StatusOK || !bytes.Equal(got.Response.Data, []byte{0x12, 0x34}) ||
			hex.EncodeToString(got.RawTX) != tx || hex.EncodeToString(got.RawRX) != rx || got.Duration <= 0 {
			t.Fatalf("%s poll: status %s, TX %x, RX %x, duration %s, error %v",
				mode, got.Status(), got.RawTX, got.RawRX, got.Duration, got.Err)
		}
	}

	for _, tt := range []struct {
		state scheduler.HealthState
		tx    string
	}{
		{scheduler.Degraded, "000200000006020300000001"},
		{scheduler.Offline, "000400000006020300000001"},
	} {
		if err := manager.TriggerTask(ctx, offlineDevice, "read"); err != nil {
			t.Fatal(err)
		}
		got := await(t, offline)
		if got.Status() != modbus.StatusTimeout || hex.EncodeToString(got.RawTX) != tt.tx || len(got.RawRX) != 0 {
			t.Fatalf("offline poll: status %s, TX %x, RX %x, error %v", got.Status(), got.RawTX, got.RawRX, got.Err)
		}
		select {
		case extra := <-offline:
			t.Fatalf("ResultCh emitted more than the final job result: %+v", extra)
		default:
		}
		if health, ok := manager.DeviceHealth(offlineDevice); !ok || health.State != tt.state {
			t.Fatalf("device health = %+v, want %s", health, tt.state)
		}
	}
	if err := manager.TriggerTask(ctx, offlineDevice, "read"); !errors.Is(err, scheduler.ErrDeviceOffline) {
		t.Fatalf("admission for offline device = %v", err)
	}

	if err := manager.TriggerTask(ctx, string(tcp)+"-meter", "read"); err != nil {
		t.Fatal(err)
	}
	if got := await(t, polls[tcp]); got.Status() != modbus.StatusOK {
		t.Fatalf("healthy TCP peer on the same channel: %s (%v)", got.Status(), got.Err)
	}

	exception := await(t, submit(t, manager, manual(string(rtuTCP), 1)))
	if exception.Status() != modbus.StatusException || exception.Response.ExceptionCode != 2 {
		t.Fatalf("RTU-over-TCP exception response = %+v", exception)
	}
	crcRequest := manual(string(rtuUDP), 2)
	crcRequest.DeviceID, crcRequest.TaskID = string(rtuUDP)+"-meter", "recover"
	crcRequest.Timeout = 90 * time.Millisecond
	recovered := await(t, submit(t, manager, crcRequest))
	if recovered.Status() != modbus.StatusOK || !bytes.Equal(recovered.Response.Data, []byte{0x12, 0x34}) {
		t.Fatalf("RTU-over-UDP retry result = %+v", recovered)
	}
	const retryTX = "01030002000125ca"
	crcFrames := assertDiagnosticFrames(t, ring, diagnostics.Filter{ChannelID: string(rtuUDP), DeviceID: crcRequest.DeviceID, Result: diagnostics.ResultCRCError},
		"recover", retryTX, "0103021234b5b3")
	udpOK := ring.Query(diagnostics.Filter{ChannelID: string(rtuUDP), DeviceID: crcRequest.DeviceID, Result: diagnostics.ResultOK})
	if len(udpOK) != 4 || udpOK[2].TaskID != "recover" || udpOK[2].Direction != diagnostics.DirectionTX || udpOK[2].Hex != retryTX ||
		udpOK[3].TaskID != "recover" || udpOK[3].Direction != diagnostics.DirectionRX || udpOK[3].Hex != "0103021234b533" ||
		udpOK[2].DurationMS != float64(recovered.Duration)/float64(time.Millisecond) || udpOK[2].Seq <= crcFrames[1].Seq {
		t.Fatalf("RTU-over-UDP successful frames = %+v", udpOK)
	}
	assertDiagnosticFrames(t, ring, diagnostics.Filter{ChannelID: string(tcp), DeviceID: offlineDevice, Result: diagnostics.ResultTimeout}, "read",
		"000100000006020300000001", "000200000006020300000001", "000300000006020300000001", "000400000006020300000001")

	for _, tt := range []struct {
		mode                      transport.Mode
		retries                   uint64
		attempts, successes       int
		timeouts, crc, exceptions int
	}{{tcp, 2, 6, 2, 4, 0, 0}, {rtuTCP, 0, 2, 1, 0, 0, 1}, {rtuUDP, 1, 3, 2, 0, 1, 0}} {
		got, ok := manager.ChannelStats(string(tt.mode))
		if !ok || !got.Connected || got.QueueDepth != 0 || got.Dropped != 0 ||
			got.Transactions != uint64(tt.attempts) || got.Retries != tt.retries {
			t.Errorf("%s scheduler stats = %+v, want %d attempts and %d retries", tt.mode, got, tt.attempts, tt.retries)
		}
		frames := ring.Query(diagnostics.Filter{ChannelID: string(tt.mode)})
		if len(frames) != 2*tt.attempts-tt.timeouts {
			t.Fatalf("%s frames = %+v", tt.mode, frames)
		}
		want := diagnostics.ChannelStats{
			Attempts: tt.attempts, Successes: tt.successes, Timeouts: tt.timeouts, CRCErrors: tt.crc,
			Exceptions: tt.exceptions, SuccessRate: float64(tt.successes) / float64(tt.attempts),
		}
		var total time.Duration
		for i, frame := range frames {
			if frame.Mode != string(tt.mode) || frame.Timestamp.IsZero() || frame.DurationMS <= 0 ||
				(i > 0 && frame.Seq <= frames[i-1].Seq) {
				t.Fatalf("%s invalid diagnostic frame: %+v", tt.mode, frame)
			}
			if frame.Direction == diagnostics.DirectionRX {
				if i == 0 || frames[i-1].Direction != diagnostics.DirectionTX || frame.Seq != frames[i-1].Seq+1 ||
					frame.Result != frames[i-1].Result || frame.Timestamp != frames[i-1].Timestamp || frame.DurationMS != frames[i-1].DurationMS {
					t.Fatalf("%s RX has no matching TX: %+v", tt.mode, frame)
				}
				continue
			}
			duration := time.Duration(math.Round(frame.DurationMS * float64(time.Millisecond)))
			if i == 0 {
				want.MinDuration = duration
			}
			want.MinDuration = min(want.MinDuration, duration)
			want.MaxDuration = max(want.MaxDuration, duration)
			total += duration
		}
		want.AverageDuration = total / time.Duration(tt.attempts)
		if got := ring.ChannelStats(string(tt.mode)); got != want {
			t.Errorf("%s diagnostic stats = %+v, want %+v", tt.mode, got, want)
		}
	}
}

func assertDiagnosticFrames(t *testing.T, ring *diagnostics.RingBuffer, filter diagnostics.Filter, task string, wantHex ...string) []diagnostics.Frame {
	t.Helper()
	frames := ring.Query(filter)
	if len(frames) != len(wantHex) {
		t.Fatalf("diagnostic frames for %+v = %+v, want %v", filter, frames, wantHex)
	}
	for i, frame := range frames {
		direction := diagnostics.DirectionTX
		if filter.Result == diagnostics.ResultCRCError && i == 1 {
			direction = diagnostics.DirectionRX
		}
		if frame.TaskID != task || frame.Direction != direction || frame.Hex != wantHex[i] || frame.ErrorMsg == "" {
			t.Fatalf("diagnostic frame %d for %+v = %+v, want %s %s", i, filter, frame, direction, wantHex[i])
		}
	}
	return frames
}

func startLoopbackSlaves(t *testing.T) map[transport.Mode]string {
	t.Helper()
	// Go does not export a package's _test.go helpers to another test package.
	// Build and run the Modbus test binary so both suites use the same fixture.
	binary := filepath.Join(t.TempDir(), "modbus.test")
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), time.Minute)
	defer cancelBuild()
	build := exec.CommandContext(buildCtx, "go", "test", "-c", "-o", binary, "../modbus")
	build.Env = append(build.Environ(), "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build Modbus mock: %v\n%s", err, out)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestMockSlaveProcess$")
	cmd.Env = append(cmd.Environ(), "EDGELINK_TEST_MOCK_SLAVE=1")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		output, _ := io.ReadAll(stdout)
		if err := cmd.Wait(); err != nil {
			t.Errorf("Modbus mock exited: %v\n%s%s", err, output, stderr.Bytes())
		}
	})
	var addresses map[transport.Mode]string
	if err := json.NewDecoder(stdout).Decode(&addresses); err != nil {
		t.Fatalf("read mock addresses: %v", err)
	}
	for _, mode := range []transport.Mode{transport.ModeTCP, transport.ModeRTUOverTCP, transport.ModeRTUOverUDP} {
		if addresses[mode] == "" {
			t.Fatalf("missing %s mock address", mode)
		}
	}
	return addresses
}
