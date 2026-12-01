// Command modbussim serves deterministic Modbus TCP registers for local
// acceptance runs and manual integration checks. It is test tooling, not part
// of the EdgeLink gateway binary.
//
// The register map is intentionally small and stable:
//
//	0       voltage (uint16, 2300 -> 230.0 with scale 0.1)
//	1-2     counter (uint32, increments once per read)
//	3       temperature (uint16, 250 -> 25.0 with scale 0.1)
//	4       low word of the read counter
//
// Function codes 01, 02, 03, 04, 05 and 06 are supported.
package main

import (
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/modbus"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:1502", "TCP listen address")
	unit := flag.Int("unit", 1, "Modbus unit/slave id (1-247)")
	name := flag.String("name", "sim", "log name")
	flag.Parse()

	if *unit < 1 || *unit > 247 {
		log.Fatalf("unit id must be in 1..247")
	}
	server := &simulator{unit: uint8(*unit), name: *name, registers: map[uint16]uint16{
		0: 2300, // 230.0 V with scale 0.1
		3: 250,  // 25.0 degC with scale 0.1
	}}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatalf("listen: %v", err)
	}
	log.Printf("modbussim %s listening on %s unit=%d", *name, listener.Addr(), *unit)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		_ = listener.Close()
	}()

	var connections sync.WaitGroup
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Printf("accept: %v", err)
			continue
		}
		connections.Add(1)
		go func() {
			defer connections.Done()
			server.serve(conn)
		}()
	}
	connections.Wait()
	log.Printf("modbussim %s stopped after %d reads", *name, server.reads.Load())
}

type simulator struct {
	name      string
	unit      uint8
	registers map[uint16]uint16
	mu        sync.Mutex
	counter   uint32
	reads     atomic.Uint64
}

func (s *simulator) serve(conn net.Conn) {
	defer conn.Close()
	address := conn.RemoteAddr().String()
	for {
		frame, err := readMBAP(conn)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				log.Printf("%s: read from %s: %v", s.name, address, err)
			}
			return
		}
		response, send := s.handle(frame)
		if send {
			if _, err := conn.Write(response); err != nil {
				log.Printf("%s: write to %s: %v", s.name, address, err)
				return
			}
		}
	}
}

// readMBAP returns one complete Modbus TCP ADU. Connection deadlines keep a
// stale client from pinning the simulator forever.
func readMBAP(conn net.Conn) ([]byte, error) {
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Minute))
	header := make([]byte, 7)
	if _, err := io.ReadFull(conn, header); err != nil {
		return nil, err
	}
	if proto := binary.BigEndian.Uint16(header[2:4]); proto != 0 {
		return nil, fmt.Errorf("protocol id %d", proto)
	}
	length := int(binary.BigEndian.Uint16(header[4:6]))
	if length < 2 || length > 254 {
		return nil, fmt.Errorf("invalid MBAP length %d", length)
	}
	body := make([]byte, length-1)
	if _, err := io.ReadFull(conn, body); err != nil {
		return nil, err
	}
	frame := make([]byte, 7+len(body))
	copy(frame, header)
	copy(frame[7:], body)
	return frame, nil
}

func (s *simulator) handle(frame []byte) ([]byte, bool) {
	txID := binary.BigEndian.Uint16(frame[:2])
	unitID := frame[6]
	pdu := frame[7:]
	if len(pdu) == 0 {
		return nil, false
	}
	header := func(payload []byte) []byte {
		result := make([]byte, 7, 7+len(payload))
		binary.BigEndian.PutUint16(result[:2], txID)
		binary.BigEndian.PutUint16(result[4:6], uint16(1+len(payload)))
		result[6] = unitID
		return append(result, payload...)
	}
	if unitID != s.unit {
		// Another unit on the same line: stay silent so a misconfigured client
		// times out instead of accepting a wrong-device reply.
		return nil, false
	}
	req, err := modbus.DecodeRequestPDU(unitID, pdu)
	if err != nil {
		return header(modbus.EncodeExceptionPDU(modbus.FunctionCode(pdu[0]), 0x01)), true
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch req.Function {
	case modbus.FCReadCoils, modbus.FCReadDiscreteInputs:
		data := make([]byte, (int(req.Quantity)+7)/8)
		for i := 0; i < int(req.Quantity); i++ {
			if s.registers[req.Address+uint16(i)]&1 != 0 {
				data[i/8] |= 1 << (i % 8)
			}
		}
		response, err := modbus.EncodeResponsePDU(modbus.Response{Function: req.Function, Data: data}, req)
		if err != nil {
			return header(modbus.EncodeExceptionPDU(req.Function, 0x04)), true
		}
		return header(response), true
	case modbus.FCReadHoldingRegisters, modbus.FCReadInputRegisters:
		s.advance()
		data := make([]byte, int(req.Quantity)*2)
		for i := 0; i < int(req.Quantity); i++ {
			binary.BigEndian.PutUint16(data[i*2:], s.registers[req.Address+uint16(i)])
		}
		response, err := modbus.EncodeResponsePDU(modbus.Response{Function: req.Function, Data: data}, req)
		if err != nil {
			return header(modbus.EncodeExceptionPDU(req.Function, 0x04)), true
		}
		return header(response), true
	case modbus.FCWriteSingleRegister:
		s.registers[req.Address] = binary.BigEndian.Uint16(req.Data)
		return header(s.writeEcho(req)), true
	case modbus.FCWriteSingleCoil:
		if binary.BigEndian.Uint16(req.Data) == 0xFF00 {
			s.registers[req.Address] = 1
		} else {
			s.registers[req.Address] = 0
		}
		return header(s.writeEcho(req)), true
	default:
		return header(modbus.EncodeExceptionPDU(req.Function, 0x01)), true
	}
}

// advance moves the simulated counter once per register read so every poll
// produces a new engineering value.
func (s *simulator) advance() {
	s.reads.Add(1)
	s.counter++
	s.registers[1] = uint16(s.counter >> 16)
	s.registers[2] = uint16(s.counter)
	s.registers[4] = uint16(s.counter)
}

func (s *simulator) writeEcho(req modbus.Request) []byte {
	echo := make([]byte, 5)
	echo[0] = byte(req.Function)
	binary.BigEndian.PutUint16(echo[1:3], req.Address)
	copy(echo[3:], req.Data)
	return echo
}
