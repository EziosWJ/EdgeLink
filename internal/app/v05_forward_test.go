package app_test

import (
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/app"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

// tcpAckServer reads one JSON payload per message and answers with 0x0a.
type tcpAckServer struct {
	listener net.Listener
	port     int
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	closed   atomic.Bool
	received atomic.Int64
	wg       sync.WaitGroup

	recordsMu sync.Mutex
	records   []int64
}

func startAckServer(t *testing.T, port int) *tcpAckServer {
	t.Helper()
	listener, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		t.Fatal(err)
	}
	s := &tcpAckServer{listener: listener, port: listener.Addr().(*net.TCPAddr).Port, conns: make(map[net.Conn]struct{})}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns[conn] = struct{}{}
			s.mu.Unlock()
			s.wg.Add(1)
			go s.serve(conn)
		}
	}()
	return s
}

func (s *tcpAckServer) serve(conn net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()
	decoder := json.NewDecoder(conn)
	for {
		var payload struct {
			MsgID string `json:"msg_id"`
			TSMS  int64  `json:"ts_ms"`
		}
		if err := decoder.Decode(&payload); err != nil {
			return
		}
		s.recordsMu.Lock()
		s.records = append(s.records, payload.TSMS)
		s.recordsMu.Unlock()
		s.received.Add(1)
		if _, err := conn.Write([]byte{0x0a}); err != nil {
			return
		}
	}
}

func (s *tcpAckServer) timestamps() []int64 {
	s.recordsMu.Lock()
	defer s.recordsMu.Unlock()
	return append([]int64(nil), s.records...)
}

func (s *tcpAckServer) close() {
	s.closed.Store(true)
	_ = s.listener.Close()
	s.mu.Lock()
	for conn := range s.conns {
		_ = conn.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func forwardTarget(id string, port int) config.ForwardTarget {
	return config.ForwardTarget{
		ID: id, Enabled: true, Type: "tcp_custom",
		Trigger: config.ForwardTrigger{Mode: "periodic", IntervalMS: 20},
		Points:  []string{"dev_meter.pt_low"},
		Format:  "json_default",
		TCPCustom: &config.CustomProtocol{
			Host: "127.0.0.1", Port: port, AckMode: "match",
			AckHex: "0a", AckTimeoutMS: 200,
		},
		Queue: config.ForwardQueue{
			MaxItems: 1000, MaxBytes: 1 << 20, BatchSize: 50,
			RetryMinMS: 20, RetryMaxMS: 50, MaxPayloadBytes: 65536,
		},
	}
}

func TestV05ForwardTargetOutageBacklogAndRecovery(t *testing.T) {
	portA := 0
	serverA := startAckServer(t, 0)
	portA = serverA.port
	serverB := startAckServer(t, 0)
	defer serverB.close()

	upstreamPort, _ := v03Slave(t, func(request []byte) []byte { return v03ReadReply(request, 9) })
	bundle := v05Bundle(upstreamPort)
	bundle.ForwardTargets = []config.ForwardTarget{forwardTarget("fwd_a", portA), forwardTarget("fwd_b", serverB.port)}
	dir := t.TempDir()
	persistence, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	rt, err := app.NewRuntime(t.Context(), bundle, nil, app.WithStorage(persistence))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	deadline := time.Now().Add(3 * time.Second)
	for serverA.received.Load() == 0 || serverB.received.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("initial forwarding did not reach both targets: a=%d b=%d",
				serverA.received.Load(), serverB.received.Load())
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Target A disappears. Its worker must accumulate a durable backlog while
	// target B keeps delivering.
	serverA.close()
	baselineB := serverB.received.Load()
	deadline = time.Now().Add(3 * time.Second)
	for {
		backlog, err := persistence.ForwardTargetBacklog(t.Context(), "fwd_a")
		if err != nil {
			t.Fatal(err)
		}
		if backlog >= 20 && serverB.received.Load() >= baselineB+5 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("outage did not isolate targets: backlog=%d b=%d (baseline %d)",
				backlog, serverB.received.Load(), baselineB)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if rt.Backlog() < 20 {
		t.Fatalf("runtime forward backlog metric = %d", rt.Backlog())
	}

	// Bring A back on the same port: the queued rows replay and drain.
	serverA = startAckServer(t, portA)
	defer serverA.close()
	deadline = time.Now().Add(5 * time.Second)
	for {
		backlog, err := persistence.ForwardTargetBacklog(t.Context(), "fwd_a")
		if err != nil {
			t.Fatal(err)
		}
		if backlog == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue did not drain after recovery: backlog=%d", backlog)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if serverA.received.Load() < 20 {
		t.Fatalf("recovered target received only %d messages", serverA.received.Load())
	}
	if serverB.received.Load() <= baselineB {
		t.Fatalf("target B stopped during A recovery: %d", serverB.received.Load())
	}
	timestamps := serverA.timestamps()
	for i := 1; i < len(timestamps); i++ {
		if timestamps[i] < timestamps[i-1] {
			t.Fatalf("replay order regressed at %d: %v", i, timestamps[i-2:i+1])
		}
	}
}
