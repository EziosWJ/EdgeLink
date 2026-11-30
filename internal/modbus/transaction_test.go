package modbus

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/transport"
)

const testIOTimeout = 2 * time.Second

var readRegister = Request{SlaveID: 1, Function: FCReadHoldingRegisters, Quantity: 1}

func rtuReply(payload ...byte) []byte {
	return binary.LittleEndian.AppendUint16(payload, CRC16(payload))
}

func mbapReply(id uint16, body ...byte) []byte {
	return append([]byte{byte(id >> 8), byte(id), 0, 0, 0, byte(len(body))}, body...)
}

func tcpPair(t *testing.T, mode transport.Mode) (*transport.TCPConn, net.Conn) {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	_ = listener.SetDeadline(time.Now().Add(testIOTimeout))
	client := transport.NewTCP(listener.Addr().String(), mode, testIOTimeout)
	if err := client.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	peer, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = peer.Close() })
	_ = peer.SetDeadline(time.Now().Add(testIOTimeout))
	return client, peer
}

func exchangeOnTCP(t *testing.T, peer net.Conn, request []byte, reply func() error) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		got := make([]byte, len(request))
		if _, err := io.ReadFull(peer, got); err != nil {
			done <- err
			return
		}
		if !bytes.Equal(got, request) {
			done <- fmt.Errorf("request = %x, want %x", got, request)
			return
		}
		done <- reply()
	}()
	return done
}

func TestExecutorTCPFragmentedAndCoalesced(t *testing.T) {
	client, peer := tcpPair(t, transport.ModeTCP)
	executor := NewExecutor(client)
	first := mbapReply(0, 1, 3, 2, 0x12, 0x34)
	extra := mbapReply(99, 1, 3, 2, 0xfe, 0xed)
	request, _ := EncodeMBAP(readRegister, 0)
	// This loopback exchange delays the final part of the first header, then
	// puts the rest of the first frame and an unsolicited frame in one write.
	done := exchangeOnTCP(t, peer, request, func() error {
		if _, err := peer.Write(first[:3]); err != nil {
			return err
		}
		time.Sleep(15 * time.Millisecond)
		_, err := peer.Write(append(bytes.Clone(first[3:]), extra...))
		return err
	})
	got := executor.Execute(context.Background(), readRegister, testIOTimeout)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	assertResult(t, got, StatusOK, first)
	if !bytes.Equal(got.RawTX, request) || !bytes.Equal(got.Response.Data, []byte{0x12, 0x34}) {
		t.Fatalf("unexpected result: %+v", got)
	}

	// Leave the extra frame queued so the next transaction also tests pre-send drain.
	second := mbapReply(1, 1, 3, 2, 0xab, 0xcd)
	request, _ = EncodeMBAP(readRegister, 1)
	done = exchangeOnTCP(t, peer, request, func() error {
		_, err := peer.Write(second)
		return err
	})
	got = executor.Execute(context.Background(), readRegister, testIOTimeout)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	assertResult(t, got, StatusOK, second)
}

func TestExecutorTCPValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		frame  []byte
		status TransactionStatus
		closed bool
	}{
		{"protocol", []byte{0, 0, 0, 1, 0, 5}, StatusIOError, true},
		{"length too short", []byte{0, 0, 0, 0, 0, 1}, StatusIOError, true},
		{"length too long", []byte{0, 0, 0, 0, 0, 255}, StatusIOError, true},
		{"transaction id", mbapReply(1, 1, 3, 2, 0, 1), StatusIOError, false},
		{"unit id", mbapReply(0, 2, 3, 2, 0, 1), StatusIOError, false},
		{"function", mbapReply(0, 1, 4, 2, 0, 1), StatusIOError, false},
		{"byte count", mbapReply(0, 1, 3, 4, 0, 1), StatusIOError, false},
		{"exception", mbapReply(0, 1, 0x83, 2), StatusException, false},
		{"incomplete header", []byte{0, 0}, StatusTimeout, true},
		{"incomplete body", mbapReply(0, 1, 3, 2, 0, 1)[:9], StatusTimeout, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, peer := tcpPair(t, transport.ModeTCP)
			request, _ := EncodeMBAP(readRegister, 0)
			done := exchangeOnTCP(t, peer, request, func() error {
				_, err := peer.Write(tc.frame)
				return err
			})
			timeout := testIOTimeout
			if tc.status == StatusTimeout {
				timeout = 80 * time.Millisecond
			}
			got := NewExecutor(client).Execute(context.Background(), readRegister, timeout)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			assertResult(t, got, tc.status, tc.frame)
			if client.IsOpen() == tc.closed {
				t.Fatalf("IsOpen = %v, want %v", client.IsOpen(), !tc.closed)
			}
			if tc.status == StatusException && (got.Err != nil || got.Response.ExceptionCode != 2) {
				t.Fatalf("exception result = %+v", got)
			}
		})
	}
}

func TestExecutorRTUOverTCPLateNoise(t *testing.T) {
	client, peer := tcpPair(t, transport.ModeRTUOverTCP)
	executor := NewExecutor(client)
	old := readRegister
	old.SlaveID = 2
	request, _ := EncodeRTU(old)
	done := exchangeOnTCP(t, peer, request, func() error { return nil })
	assertResult(t, executor.Execute(context.Background(), old, 80*time.Millisecond), StatusTimeout, nil)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	badCRC := rtuReply(1, 3, 2, 0, 1)
	badCRC[len(badCRC)-1] ^= 0xff
	late := rtuReply(2, 3, 2, 0xfe, 0xed)
	wrongFunction := rtuReply(1, 4, 2, 0, 9)
	firstChunk := bytes.Join([][]byte{{0xff, 1, 3, 250}, late, badCRC, wrongFunction}, nil)
	good := rtuReply(1, 3, 2, 0x12, 0x34)
	request, _ = EncodeRTU(readRegister)
	done = exchangeOnTCP(t, peer, request, func() error {
		if _, err := peer.Write(append(firstChunk, good[:1]...)); err != nil {
			return err
		}
		time.Sleep(15 * time.Millisecond)
		_, err := peer.Write(good[1:])
		return err
	})
	got := executor.Execute(context.Background(), readRegister, testIOTimeout)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	assertResult(t, got, StatusOK, good)
}

func TestExecutorRTUStreamValidation(t *testing.T) {
	write := Request{SlaveID: 1, Function: FCWriteMultipleRegisters, Address: 3, Quantity: 1, Data: []byte{1, 2}}
	badCRC := rtuReply(1, 3, 2, 0, 1)
	badCRC[len(badCRC)-1] ^= 0xff
	large := rtuReply(append([]byte{1, 3, 255}, make([]byte, 255)...)...)
	for _, tc := range []struct {
		name   string
		req    Request
		frame  []byte
		status TransactionStatus
	}{
		{"crc", readRegister, badCRC, StatusCRCError},
		{"wrong byte count", readRegister, rtuReply(1, 3, 1, 0), StatusIOError},
		{"oversized byte count", readRegister, large, StatusIOError},
		{"exception", readRegister, rtuReply(1, 0x83, 2), StatusException},
		{"write echo", write, rtuReply(1, 0x10, 0, 3, 0, 1), StatusOK},
		{"wrong write echo", write, rtuReply(1, 0x10, 0, 4, 0, 1), StatusIOError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, peer := tcpPair(t, transport.ModeRTUOverTCP)
			request, _ := EncodeRTU(tc.req)
			done := exchangeOnTCP(t, peer, request, func() error {
				_, err := peer.Write(tc.frame)
				return err
			})
			got := NewExecutor(client).Execute(context.Background(), tc.req, 120*time.Millisecond)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			assertResult(t, got, tc.status, tc.frame)
		})
	}
}

func TestExecutorUDPWrongSourceAndDatagramBoundary(t *testing.T) {
	for _, strict := range []bool{true, false} {
		name := "strict"
		if !strict {
			name = "permissive"
		}
		t.Run(name, func(t *testing.T) {
			peer, wrong := listenUDP(t), listenUDP(t)
			client := transport.NewUDP(peer.LocalAddr().String(), strict)
			if err := client.Open(context.Background()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = client.Close() })
			good, spoof := rtuReply(1, 3, 2, 0x12, 0x34), rtuReply(1, 3, 2, 0xfe, 0xed)
			want := good
			if !strict {
				want = spoof
			}
			done := make(chan error, 1)
			go func() {
				buf := make([]byte, 256)
				_, from, err := peer.ReadFromUDP(buf)
				if err != nil {
					done <- err
					return
				}
				if _, err := wrong.WriteToUDP(spoof, from); err != nil {
					done <- err
					return
				}
				if strict {
					// A legal frame prefix in an oversized datagram, plus fragments
					// spread across two datagrams, must never decode as one frame.
					oversized := append(bytes.Clone(spoof), make([]byte, 256)...)
					for _, part := range [][]byte{oversized, good[:3], good[3:], good} {
						if _, err := peer.WriteToUDP(part, from); err != nil {
							done <- err
							return
						}
					}
				}
				done <- nil
			}()
			got := NewExecutor(client).Execute(context.Background(), readRegister, testIOTimeout)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			assertResult(t, got, StatusOK, want)
		})
	}
}

func TestExecutorCancelWhileAwaitingResponse(t *testing.T) {
	client, peer := tcpPair(t, transport.ModeTCP)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request, _ := EncodeMBAP(readRegister, 0)
	done := exchangeOnTCP(t, peer, request, func() error {
		time.Sleep(40 * time.Millisecond)
		cancel()
		return nil
	})
	got := NewExecutor(client).Execute(ctx, readRegister, testIOTimeout)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	assertResult(t, got, StatusIOError, nil)
	if !errors.Is(got.Err, context.Canceled) || got.Duration > 500*time.Millisecond {
		t.Fatalf("canceled transaction = %+v", got)
	}
}

func TestExecutorRejectsInvalidRequestAndExpiredContext(t *testing.T) {
	// A closed connection makes any unintended I/O observable as net.ErrClosed.
	executor := NewExecutor(transport.NewTCP("", transport.ModeTCP, testIOTimeout))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		ctx     context.Context
		req     Request
		timeout time.Duration
		want    error
	}{
		{context.Background(), Request{}, testIOTimeout, ErrInvalidSlaveID},
		{ctx, readRegister, testIOTimeout, context.Canceled},
		{context.Background(), readRegister, 0, context.DeadlineExceeded},
	} {
		got := executor.Execute(tc.ctx, tc.req, tc.timeout)
		if !errors.Is(got.Err, tc.want) || len(got.RawTX) != 0 {
			t.Fatalf("result = %+v, want %v with no request", got, tc.want)
		}
	}
}

func listenUDP(t *testing.T) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(testIOTimeout))
	return conn
}

func assertResult(t *testing.T, got TransactionResult, status TransactionStatus, rx []byte) {
	t.Helper()
	if got.Status() != status || !bytes.Equal(got.RawRX, rx) || got.Duration <= 0 {
		t.Fatalf("result status=%s, rx=%x, duration=%s, err=%v; want status=%s, rx=%x",
			got.Status(), got.RawRX, got.Duration, got.Err, status, rx)
	}
}
