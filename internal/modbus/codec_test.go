package modbus

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"
)

const goldenTxID uint16 = 0x1234

var goldenFrames = []struct {
	request                                  Request
	requestPDU, responsePDU, exceptionPDU    string
	requestRTU, responseRTU, exceptionRTU    string
	requestMBAP, responseMBAP, exceptionMBAP string
	responseData                             string
}{
	{Request{SlaveID: 17, Function: FCReadCoils, Address: 19, Quantity: 10},
		"010013000a", "0102cd01", "8102",
		"11010013000a4f58", "110102cd01ed6f", "118102c054",
		"12340000000611010013000a", "123400000005110102cd01", "123400000003118102", "cd01"},
	{Request{SlaveID: 17, Function: FCReadDiscreteInputs, Address: 196, Quantity: 9},
		"0200c40009", "02023501", "8202",
		"110200c40009fb61", "1102023501aeeb", "118202c0a4",
		"123400000006110200c40009", "1234000000051102023501", "123400000003118202", "3501"},
	{Request{SlaveID: 17, Function: FCReadHoldingRegisters, Address: 107, Quantity: 3},
		"03006b0003", "0306022b00000064", "8302",
		"1103006b00037687", "110306022b00000064c8ba", "118302c134",
		"1234000000061103006b0003", "123400000009110306022b00000064", "123400000003118302", "022b00000064"},
	{Request{SlaveID: 17, Function: FCReadInputRegisters, Address: 8, Quantity: 1},
		"0400080001", "0402000a", "8402",
		"110400080001b298", "110402000af8f4", "118402c304",
		"123400000006110400080001", "123400000005110402000a", "123400000003118402", "000a"},
	{Request{SlaveID: 17, Function: FCWriteSingleCoil, Address: 172, Quantity: 1, Data: []byte{0xff, 0}},
		"0500acff00", "0500acff00", "8502",
		"110500acff004e8b", "110500acff004e8b", "118502c294",
		"123400000006110500acff00", "123400000006110500acff00", "123400000003118502", "00acff00"},
	{Request{SlaveID: 17, Function: FCWriteSingleRegister, Address: 1, Quantity: 1, Data: []byte{0, 3}},
		"0600010003", "0600010003", "8602",
		"1106000100039a9b", "1106000100039a9b", "118602c264",
		"123400000006110600010003", "123400000006110600010003", "123400000003118602", "00010003"},
	{Request{SlaveID: 17, Function: FCWriteMultipleCoils, Address: 19, Quantity: 10, Data: []byte{0xcd, 1}},
		"0f0013000a02cd01", "0f0013000a", "8f02",
		"110f0013000a02cd01bf0b", "110f0013000a2699", "118f02c434",
		"123400000009110f0013000a02cd01", "123400000006110f0013000a", "123400000003118f02", "0013000a"},
	{Request{SlaveID: 17, Function: FCWriteMultipleRegisters, Address: 1, Quantity: 2, Data: []byte{0, 10, 1, 2}},
		"100001000204000a0102", "1000010002", "9002",
		"11100001000204000a0102c6f0", "1110000100021298", "119002cc04",
		"12340000000b11100001000204000a0102", "123400000006111000010002", "123400000003119002", "00010002"},
}

func TestCRC16(t *testing.T) {
	if got := CRC16([]byte("123456789")); got != 0x4b37 {
		t.Fatalf("CRC16 = %#04x, want 0x4b37", got)
	}
	if got := CRC16(nil); got != 0xffff {
		t.Fatalf("CRC16(nil) = %#04x, want 0xffff", got)
	}
}

func TestGoldenFrames(t *testing.T) {
	for _, golden := range goldenFrames {
		t.Run(fmt.Sprintf("%02X", golden.request.Function), func(t *testing.T) {
			req := golden.request
			for _, wire := range []struct {
				name                         string
				request, response, exception string
				encode                       func() ([]byte, error)
				decode                       func([]byte) (Response, error)
			}{
				{"PDU", golden.requestPDU, golden.responsePDU, golden.exceptionPDU,
					func() ([]byte, error) { return EncodePDU(req) },
					func(frame []byte) (Response, error) { return DecodePDU(frame, req) }},
				{"RTU", golden.requestRTU, golden.responseRTU, golden.exceptionRTU,
					func() ([]byte, error) { return EncodeRTU(req) },
					func(frame []byte) (Response, error) { return DecodeRTU(frame, req) }},
				{"MBAP", golden.requestMBAP, golden.responseMBAP, golden.exceptionMBAP,
					func() ([]byte, error) { return EncodeMBAP(req, goldenTxID) },
					func(frame []byte) (Response, error) { return DecodeMBAP(frame, req, goldenTxID) }},
			} {
				t.Run(wire.name, func(t *testing.T) {
					got, err := wire.encode()
					if err != nil || !bytes.Equal(got, fromHex(t, wire.request)) {
						t.Fatalf("encode = %x, %v, want %s", got, err, wire.request)
					}
					for _, response := range []struct {
						hex       string
						exception byte
						data      []byte
					}{
						{wire.response, 0, fromHex(t, golden.responseData)},
						{wire.exception, 2, nil},
					} {
						frame := fromHex(t, response.hex)
						got, err := wire.decode(frame)
						if err != nil || got.SlaveID != req.SlaveID || got.Function != req.Function ||
							got.ExceptionCode != response.exception || !bytes.Equal(got.Data, response.data) {
							t.Fatalf("decode %x = %+v, %v", frame, got, err)
						}
						for size := range len(frame) {
							if _, err := wire.decode(frame[:size]); err == nil {
								t.Fatalf("accepted truncated frame %x", frame[:size])
							}
						}
						if _, err := wire.decode(append(bytes.Clone(frame), 0)); err == nil {
							t.Fatalf("accepted extra byte after %x", frame)
						}
						if wire.name == "RTU" {
							frame[len(frame)-1] ^= 1
							if _, err := wire.decode(frame); !errors.Is(err, ErrCRC) {
								t.Fatalf("corrupt CRC in %x: got %v, want ErrCRC", frame, err)
							}
						}
						clear(frame)
						if !bytes.Equal(got.Data, response.data) {
							t.Fatalf("response data changed after mutating input: %x", got.Data)
						}
					}
				})
			}
		})
	}
}

func TestRequestLimits(t *testing.T) {
	limits := []uint16{2000, 2000, 125, 125, 1, 1, 1968, 123}
	for i, golden := range goldenFrames {
		t.Run(fmt.Sprintf("%02X", golden.request.Function), func(t *testing.T) {
			req := golden.request
			req.Quantity = limits[i]
			req.Address = ^uint16(0) - (req.Quantity - 1)
			switch req.Function {
			case FCWriteMultipleCoils, FCWriteMultipleRegisters:
				req.Data = make([]byte, 246)
			}
			if _, err := EncodePDU(req); err != nil {
				t.Fatalf("valid upper boundary: %v", err)
			}
			overLimit := req
			overLimit.Address = 0
			overLimit.Quantity++
			if _, err := EncodePDU(overLimit); err == nil {
				t.Fatal("accepted quantity above limit")
			}
			if req.Quantity > 1 {
				overflow := req
				overflow.Address++
				if _, err := EncodePDU(overflow); err == nil {
					t.Fatal("accepted address range above 0xffff")
				}
				zero := req
				zero.Quantity = 0
				if _, err := EncodePDU(zero); err == nil {
					t.Fatal("accepted zero quantity")
				}
			}
		})
	}
}

func TestSingleCoilOffWithImplicitQuantity(t *testing.T) {
	req := Request{SlaveID: 247, Function: FCWriteSingleCoil, Address: 0xffff, Data: []byte{0, 0}}
	frame, err := EncodeMBAP(req, 0)
	want := fromHex(t, "000000000006f705ffff0000")
	if err != nil || !bytes.Equal(frame, want) {
		t.Fatalf("encode = %x, %v, want %x", frame, err, want)
	}
	got, err := DecodeMBAP(want, req, 0)
	if err != nil || !bytes.Equal(got.Data, want[8:]) {
		t.Fatalf("decode = %+v, %v", got, err)
	}
}

func TestInvalidRequests(t *testing.T) {
	for _, tc := range []struct {
		name string
		req  Request
	}{
		{"unknown function", Request{SlaveID: 1, Function: 0x07, Quantity: 1}},
		{"read data", Request{SlaveID: 1, Function: FCReadCoils, Quantity: 1, Data: []byte{0}}},
		{"single coil value", Request{SlaveID: 1, Function: FCWriteSingleCoil, Data: []byte{0, 1}}},
		{"short single register", Request{SlaveID: 1, Function: FCWriteSingleRegister, Data: []byte{0}}},
		{"long single register", Request{SlaveID: 1, Function: FCWriteSingleRegister, Data: []byte{0, 0, 0}}},
		{"short multiple coils", Request{SlaveID: 1, Function: FCWriteMultipleCoils, Quantity: 9, Data: []byte{0}}},
		{"coil padding", Request{SlaveID: 1, Function: FCWriteMultipleCoils, Quantity: 9, Data: []byte{0, 2}}},
		{"short multiple registers", Request{SlaveID: 1, Function: FCWriteMultipleRegisters, Quantity: 2, Data: []byte{0, 0}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := EncodePDU(tc.req); err == nil {
				t.Fatal("encoded invalid request")
			}
		})
	}

	for _, slave := range []uint8{0, 248, 255} {
		req := goldenFrames[0].request
		req.SlaveID = slave
		_, pduErr := EncodePDU(req)
		_, rtuErr := EncodeRTU(req)
		_, mbapErr := EncodeMBAP(req, goldenTxID)
		_, decodeErr := DecodePDU(fromHex(t, goldenFrames[0].responsePDU), req)
		if !errors.Is(pduErr, ErrInvalidSlaveID) || !errors.Is(rtuErr, ErrInvalidSlaveID) ||
			!errors.Is(mbapErr, ErrInvalidSlaveID) || !errors.Is(decodeErr, ErrInvalidSlaveID) {
			t.Fatalf("SlaveID %d: got %v / %v / %v / %v, want ErrInvalidSlaveID", slave, pduErr, rtuErr, mbapErr, decodeErr)
		}
	}
}

func TestMalformedResponses(t *testing.T) {
	for _, golden := range goldenFrames {
		req := golden.request
		t.Run(fmt.Sprintf("%02X", req.Function), func(t *testing.T) {
			pdu := fromHex(t, golden.responsePDU)
			wrongFC := bytes.Clone(pdu)
			wrongFC[0] = 0x7f
			invalidPDUs := [][]byte{wrongFC, {0xff, 2}, {byte(req.Function) | 0x80, 0}}
			switch req.Function {
			case FCReadCoils, FCReadDiscreteInputs, FCReadHoldingRegisters, FCReadInputRegisters:
				wrongCount := bytes.Clone(pdu)
				wrongCount[1]++
				oversized := append(wrongCount, 0)
				invalidPDUs = append(invalidPDUs, wrongCount[:len(pdu)], oversized, []byte{pdu[0], 0})
				if req.Function == FCReadCoils || req.Function == FCReadDiscreteInputs {
					padding := bytes.Clone(pdu)
					padding[len(padding)-1] |= 0x80
					invalidPDUs = append(invalidPDUs, padding)
				}
			default:
				wrongAddress, wrongWord := bytes.Clone(pdu), bytes.Clone(pdu)
				wrongAddress[2] ^= 1
				wrongWord[4] ^= 1
				invalidPDUs = append(invalidPDUs, wrongAddress, wrongWord)
			}
			for _, invalid := range invalidPDUs {
				if _, err := DecodePDU(invalid, req); err == nil {
					t.Fatalf("accepted invalid PDU %x", invalid)
				}
				rtu := append([]byte{req.SlaveID}, invalid...)
				rtu = binary.LittleEndian.AppendUint16(rtu, CRC16(rtu))
				if _, err := DecodeRTU(rtu, req); err == nil {
					t.Fatalf("accepted invalid RTU %x", rtu)
				}
				mbap := append([]byte{0x12, 0x34, 0, 0, 0, byte(len(invalid) + 1), req.SlaveID}, invalid...)
				if _, err := DecodeMBAP(mbap, req, goldenTxID); err == nil {
					t.Fatalf("accepted invalid MBAP %x", mbap)
				}
			}
		})
	}
}

func TestADUValidation(t *testing.T) {
	golden := goldenFrames[0]
	req := golden.request
	for _, tc := range []struct {
		name      string
		index     int
		value     byte
		wantError string
	}{
		{"protocol", 3, 1, "protocol ID"},
		{"transaction", 1, 0, "transaction ID"},
		{"short declared length", 5, 1, "length"},
		{"oversized declared length", 4, 1, "length"},
		{"short body", 5, 6, "length"},
		{"trailing body", 5, 4, "length"},
		{"zero unit", 6, 0, "SlaveID"},
		{"reserved unit", 6, 248, "SlaveID"},
		{"different unit", 6, 18, "slave ID mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := fromHex(t, golden.responseMBAP)
			frame[tc.index] = tc.value
			if _, err := DecodeMBAP(frame, req, goldenTxID); err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("decode %x: got %v, want %q error", frame, err, tc.wantError)
			}
		})
	}
	for _, id := range []uint8{0, 248, 18} {
		frame := fromHex(t, golden.responseRTU)
		frame[0] = id
		binary.LittleEndian.PutUint16(frame[len(frame)-2:], CRC16(frame[:len(frame)-2]))
		_, err := DecodeRTU(frame, req)
		if id == 18 {
			if err == nil || !strings.Contains(err.Error(), "slave ID mismatch") {
				t.Fatalf("decode different slave: got %v", err)
			}
		} else if !errors.Is(err, ErrInvalidSlaveID) {
			t.Fatalf("decode RTU SlaveID %d: got %v, want ErrInvalidSlaveID", id, err)
		}
	}

	req.SlaveID = 0
	_, rtuErr := DecodeRTU(fromHex(t, golden.responseRTU), req)
	_, mbapErr := DecodeMBAP(fromHex(t, golden.responseMBAP), req, goldenTxID)
	if !errors.Is(rtuErr, ErrInvalidSlaveID) || !errors.Is(mbapErr, ErrInvalidSlaveID) {
		t.Fatalf("decode expected broadcast: got %v / %v, want ErrInvalidSlaveID", rtuErr, mbapErr)
	}
}

func TestMaxSizeReadResponse(t *testing.T) {
	req := Request{SlaveID: 247, Function: FCReadHoldingRegisters, Quantity: 125}
	pdu := make([]byte, 252)
	pdu[0], pdu[1] = byte(req.Function), 250
	rtu := append([]byte{req.SlaveID}, pdu...)
	rtu = binary.LittleEndian.AppendUint16(rtu, CRC16(rtu))
	mbap := append([]byte{0xff, 0xff, 0, 0, 0, 253, req.SlaveID}, pdu...)
	rtuResponse, rtuErr := DecodeRTU(rtu, req)
	tcpResponse, tcpErr := DecodeMBAP(mbap, req, 0xffff)
	if rtuErr != nil || tcpErr != nil || len(rtuResponse.Data) != 250 || len(tcpResponse.Data) != 250 {
		t.Fatalf("max read response rejected: RTU %v, MBAP %v", rtuErr, tcpErr)
	}
	rtu = append(rtu[:len(rtu)-2], 0, 0)
	rtu = binary.LittleEndian.AppendUint16(rtu, CRC16(rtu))
	mbap = append(mbap, 0, 0)
	binary.BigEndian.PutUint16(mbap[4:6], 255)
	if _, err := DecodeRTU(rtu, req); err == nil || !strings.Contains(err.Error(), "length") {
		t.Fatalf("oversized RTU: got %v, want length error", err)
	}
	if _, err := DecodeMBAP(mbap, req, 0xffff); err == nil || !strings.Contains(err.Error(), "length") {
		t.Fatalf("oversized MBAP: got %v, want length error", err)
	}
}

func FuzzDecodeRTU(f *testing.F) {
	for i, golden := range goldenFrames {
		f.Add(uint8(i), fromHex(f, golden.responseRTU))
		f.Add(uint8(i), fromHex(f, golden.exceptionRTU))
	}
	f.Add(uint8(0), []byte{})
	f.Fuzz(func(t *testing.T, index uint8, frame []byte) {
		req := goldenFrames[int(index)%len(goldenFrames)].request
		got, err := DecodeRTU(frame, req)
		if err == nil && (len(frame) < 5 || frame[0] != req.SlaveID ||
			got.Function != req.Function || got.SlaveID != req.SlaveID ||
			CRC16(frame[:len(frame)-2]) != binary.LittleEndian.Uint16(frame[len(frame)-2:])) {
			t.Fatalf("decoded invalid RTU %x: %+v", frame, got)
		}
		if len(frame) >= 5 && len(frame) <= 256 {
			// Keep reaching the PDU parser when mutations invalidate the CRC.
			withCRC := bytes.Clone(frame)
			end := len(withCRC) - 2
			binary.LittleEndian.PutUint16(withCRC[end:], CRC16(withCRC[:end]))
			_, _ = DecodeRTU(withCRC, req)
		}
	})
}

func FuzzDecodeMBAP(f *testing.F) {
	for i, golden := range goldenFrames {
		f.Add(uint8(i), goldenTxID, fromHex(f, golden.responseMBAP))
		f.Add(uint8(i), goldenTxID, fromHex(f, golden.exceptionMBAP))
	}
	f.Add(uint8(0), uint16(0), []byte{})
	f.Fuzz(func(t *testing.T, index uint8, txID uint16, frame []byte) {
		req := goldenFrames[int(index)%len(goldenFrames)].request
		got, err := DecodeMBAP(frame, req, txID)
		if err == nil && (len(frame) < 8 || len(frame) > 260 || frame[6] != req.SlaveID ||
			got.Function != req.Function || got.SlaveID != req.SlaveID ||
			binary.BigEndian.Uint16(frame[:2]) != txID || binary.BigEndian.Uint16(frame[2:4]) != 0 ||
			int(binary.BigEndian.Uint16(frame[4:6])) != len(frame)-6) {
			t.Fatalf("decoded invalid MBAP %x: %+v", frame, got)
		}
	})
}

func fromHex(t testing.TB, encoded string) []byte {
	t.Helper()
	data, err := hex.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
