package modbus

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/diagnostics"
	"github.com/EziosWJ/EdgeLink/internal/transport"
)

type mockRead struct {
	unit     byte
	function byte
	address  uint16
	quantity uint16
}

type mockReply struct {
	delay      time.Duration
	exception  byte
	drop       bool
	corruptCRC bool
}

type mockReplyFunc func(context.Context, mockRead) mockReply

// startMockSlave serves read-register requests over loopback. The callback may
// be called concurrently for different TCP connections.
func startMockSlave(t *testing.T, mode transport.Mode, reply mockReplyFunc) string {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	var done sync.WaitGroup
	var addr string
	switch mode {
	case transport.ModeTCP, transport.ModeRTUOverTCP:
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr = listener.Addr().String()
		context.AfterFunc(ctx, func() { _ = listener.Close() })
		done.Add(1)
		go func() {
			defer done.Done()
			for {
				peer, err := listener.Accept()
				if err != nil {
					return
				}
				done.Add(1)
				go func() {
					defer done.Done()
					defer peer.Close()
					stop := context.AfterFunc(ctx, func() { _ = peer.Close() })
					defer stop()
					serveMockStream(ctx, peer, mode, reply)
				}()
			}
		}()
	case transport.ModeRTUOverUDP:
		peer, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr = peer.LocalAddr().String()
		context.AfterFunc(ctx, func() { _ = peer.Close() })
		done.Add(1)
		go func() {
			defer done.Done()
			serveMockDatagrams(ctx, peer, reply)
		}()
	default:
		t.Fatalf("unsupported mock mode %q", mode)
	}
	t.Cleanup(func() {
		cancel()
		done.Wait()
	})
	return addr
}

func serveMockStream(ctx context.Context, peer net.Conn, mode transport.Mode, reply mockReplyFunc) {
	size := 8
	if mode == transport.ModeTCP {
		size = 12
	}
	frame := make([]byte, size)
	for {
		if _, err := io.ReadFull(peer, frame); err != nil {
			return
		}
		if response := respondToMockRead(ctx, mode, frame, reply); len(response) != 0 {
			if _, err := peer.Write(response); err != nil {
				return
			}
		}
	}
}

func serveMockDatagrams(ctx context.Context, peer net.PacketConn, reply mockReplyFunc) {
	var frame [256]byte
	for {
		n, from, err := peer.ReadFrom(frame[:])
		if err != nil {
			return
		}
		response := respondToMockRead(ctx, transport.ModeRTUOverUDP, frame[:n], reply)
		if len(response) != 0 {
			if _, err := peer.WriteTo(response, from); err != nil {
				return
			}
		}
	}
}

func respondToMockRead(ctx context.Context, mode transport.Mode, frame []byte, reply mockReplyFunc) []byte {
	var payload []byte
	if mode == transport.ModeTCP {
		if len(frame) != 12 || binary.BigEndian.Uint16(frame[2:4]) != 0 || binary.BigEndian.Uint16(frame[4:6]) != 6 {
			return nil
		}
		payload = frame[6:]
	} else {
		if len(frame) != 8 || CRC16(frame[:6]) != binary.LittleEndian.Uint16(frame[6:]) {
			return nil
		}
		payload = frame[:6]
	}
	req := mockRead{
		unit: payload[0], function: payload[1],
		address: binary.BigEndian.Uint16(payload[2:4]), quantity: binary.BigEndian.Uint16(payload[4:6]),
	}
	if (req.function != 3 && req.function != 4) || req.quantity < 1 || req.quantity > 125 {
		return nil
	}

	action := reply(ctx, req)
	if action.drop {
		return nil
	}
	if action.delay > 0 {
		timer := time.NewTimer(action.delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
	}
	var response []byte
	if action.exception != 0 {
		response = []byte{req.unit, req.function | 0x80, action.exception}
	} else {
		response = []byte{req.unit, req.function, byte(req.quantity * 2)}
		for range req.quantity {
			response = append(response, 0x12, 0x34)
		}
	}
	if mode == transport.ModeTCP {
		return mbapReply(binary.BigEndian.Uint16(frame), response...)
	}
	response = rtuReply(response...)
	if action.corruptCRC {
		response[len(response)-1] ^= 0x80
	}
	return response
}

func TestMockSlaveDiagnosticsFromRealExchanges(t *testing.T) {
	for _, mode := range []transport.Mode{transport.ModeTCP, transport.ModeRTUOverTCP, transport.ModeRTUOverUDP} {
		t.Run(string(mode), func(t *testing.T) {
			const replyDelay = 20 * time.Millisecond
			addr := startMockSlave(t, mode, func(_ context.Context, req mockRead) mockReply {
				switch req.address {
				case 1:
					return mockReply{delay: replyDelay}
				case 2:
					return mockReply{exception: 2}
				case 3:
					return mockReply{corruptCRC: true}
				case 4:
					return mockReply{drop: true}
				}
				return mockReply{}
			})
			var client transport.Conn
			if mode == transport.ModeRTUOverUDP {
				client = transport.NewUDP(addr, true)
			} else {
				client = transport.NewTCP(addr, mode, testIOTimeout)
			}
			ctx := context.Background()
			if err := client.Open(ctx); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })

			ring := diagnostics.NewRingBuffer(0)
			executor := NewExecutor(client)
			type testCase struct {
				address uint16
				status  TransactionStatus
				result  diagnostics.Result
				rx      bool
			}
			tests := []testCase{
				{1, StatusOK, diagnostics.ResultOK, true},
				{2, StatusException, diagnostics.ResultException, true},
				{4, StatusTimeout, diagnostics.ResultTimeout, false},
			}
			if mode != transport.ModeTCP {
				tests = append(tests, testCase{3, StatusCRCError, diagnostics.ResultCRCError, true})
			}

			var expectedSeq uint64
			var durations time.Duration
			var minDuration, maxDuration time.Duration
			for i, tc := range tests {
				req := readRegister
				req.Address = tc.address
				timeout := testIOTimeout
				if tc.status == StatusTimeout || tc.status == StatusCRCError {
					timeout = 75 * time.Millisecond
				}
				got := executor.Execute(ctx, req, timeout)
				if got.Status() != tc.status || len(got.RawTX) == 0 || (len(got.RawRX) != 0) != tc.rx {
					t.Fatalf("address %d: status %q, TX %x, RX %x, error %v", tc.address, got.Status(), got.RawTX, got.RawRX, got.Err)
				}
				if tc.status == StatusOK && (got.Duration < replyDelay || !bytes.Equal(got.Response.Data, []byte{0x12, 0x34})) {
					t.Fatalf("delayed read returned %+v", got)
				}
				if tc.status == StatusException && got.Response.ExceptionCode != 2 {
					t.Fatalf("exception code = %d, want 2", got.Response.ExceptionCode)
				}
				// Exercise the diagnostic API directly with actual Executor outputs.
				attempt := diagnostics.Attempt{
					ChannelID: "loopback", DeviceID: "meter", TaskID: "register",
					Mode: string(mode), TX: got.RawTX, RX: got.RawRX,
					Duration: got.Duration, Result: diagnostics.Result(got.Status()),
				}
				if got.Err != nil {
					attempt.ErrorMsg = got.Err.Error()
				}
				ring.Record(attempt)
				wantFrameCount := 1
				if tc.rx {
					wantFrameCount = 2
				}
				frames := ring.Query(diagnostics.Filter{ChannelID: "loopback", DeviceID: "meter", Result: tc.result})
				if len(frames) != wantFrameCount {
					t.Fatalf("address %d: %d frames, want %d", tc.address, len(frames), wantFrameCount)
				}
				for i, frame := range frames {
					expectedSeq++
					direction, raw := diagnostics.DirectionTX, got.RawTX
					if i == 1 {
						direction, raw = diagnostics.DirectionRX, got.RawRX
					}
					wantMS := float64(got.Duration) / float64(time.Millisecond)
					if frame.Seq != expectedSeq || frame.Direction != direction || frame.Hex != fmt.Sprintf("%x", raw) ||
						frame.TaskID != "register" || frame.Mode != string(mode) || frame.Timestamp.IsZero() ||
						frame.DurationMS != wantMS || frame.ErrorMsg != attempt.ErrorMsg {
						t.Fatalf("address %d: unexpected frame %+v", tc.address, frame)
					}
				}
				durations += got.Duration
				if i == 0 || got.Duration < minDuration {
					minDuration = got.Duration
				}
				maxDuration = max(maxDuration, got.Duration)
			}
			stats := ring.ChannelStats("loopback")
			want := diagnostics.ChannelStats{
				Attempts: len(tests), Successes: 1, Timeouts: 1, CRCErrors: len(tests) - 3, Exceptions: 1,
				SuccessRate: 1 / float64(len(tests)), MinDuration: minDuration, MaxDuration: maxDuration,
				AverageDuration: durations / time.Duration(len(tests)),
			}
			if stats != want {
				t.Fatalf("diagnostics = %+v, want %+v", stats, want)
			}
		})
	}
}

// TestMockSlaveProcess exposes the same fixture to scheduler tests as a child
// test binary. Only the child process sets EDGELINK_TEST_MOCK_SLAVE.
func TestMockSlaveProcess(t *testing.T) {
	if os.Getenv("EDGELINK_TEST_MOCK_SLAVE") != "1" {
		return
	}
	addresses := make(map[transport.Mode]string)
	firstPolls := make(chan struct{})
	var arrivals atomic.Int32
	modes := []transport.Mode{transport.ModeTCP, transport.ModeRTUOverTCP, transport.ModeRTUOverUDP}
	for _, mode := range modes {
		var first sync.Once
		var crcInjected atomic.Bool
		addresses[mode] = startMockSlave(t, mode, func(ctx context.Context, req mockRead) mockReply {
			if req.unit == 2 {
				return mockReply{drop: true}
			}
			switch req.address {
			case 0:
				first.Do(func() {
					if arrivals.Add(1) == int32(len(modes)) {
						close(firstPolls)
					}
				})
				select {
				case <-firstPolls:
				case <-ctx.Done():
					return mockReply{drop: true}
				}
			case 1:
				return mockReply{exception: 2}
			case 2:
				return mockReply{corruptCRC: !crcInjected.Swap(true)}
			}
			return mockReply{}
		})
	}
	if err := json.NewEncoder(os.Stdout).Encode(addresses); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
}
