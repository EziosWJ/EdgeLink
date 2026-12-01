package modbus

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// DecodeRequestPDU decodes and validates one request PDU. unitID is the slave
// address supplied by the MBAP (or RTU) frame, since Modbus PDUs do not carry
// it themselves. The accepted ranges and data lengths match validateRequest.
func DecodeRequestPDU(unitID uint8, pdu []byte) (Request, error) {
	if len(pdu) < 1 || len(pdu) > maxPDUSize {
		return Request{}, fmt.Errorf("modbus: invalid request PDU length %d", len(pdu))
	}
	req := Request{SlaveID: unitID, Function: FunctionCode(pdu[0])}
	switch req.Function {
	case FCReadCoils, FCReadDiscreteInputs, FCReadHoldingRegisters, FCReadInputRegisters:
		if len(pdu) != 5 {
			return Request{}, fmt.Errorf("modbus: %s request PDU length %d, want 5", functionName(req.Function), len(pdu))
		}
		req.Address = binary.BigEndian.Uint16(pdu[1:3])
		req.Quantity = binary.BigEndian.Uint16(pdu[3:5])
	case FCWriteSingleCoil, FCWriteSingleRegister:
		if len(pdu) != 5 {
			return Request{}, fmt.Errorf("modbus: %s request PDU length %d, want 5", functionName(req.Function), len(pdu))
		}
		req.Address = binary.BigEndian.Uint16(pdu[1:3])
		req.Quantity = 1
		req.Data = bytes.Clone(pdu[3:5])
	case FCWriteMultipleCoils, FCWriteMultipleRegisters:
		if len(pdu) < 6 {
			return Request{}, fmt.Errorf("modbus: %s request PDU length %d, want at least 6", functionName(req.Function), len(pdu))
		}
		req.Address = binary.BigEndian.Uint16(pdu[1:3])
		req.Quantity = binary.BigEndian.Uint16(pdu[3:5])
		byteCount := int(pdu[5])
		if byteCount != len(pdu)-6 {
			return Request{}, fmt.Errorf("modbus: %s declares %d data bytes but carries %d", functionName(req.Function), byteCount, len(pdu)-6)
		}
		want := packedBitBytes(req.Quantity)
		if req.Function == FCWriteMultipleRegisters {
			want = int(req.Quantity) * 2
		}
		if byteCount != want {
			return Request{}, fmt.Errorf("modbus: %s data length %d, want %d", functionName(req.Function), byteCount, want)
		}
		req.Data = bytes.Clone(pdu[6:])
	default:
		return Request{}, fmt.Errorf("modbus: unsupported function code 0x%02x", req.Function)
	}
	if err := validateRequest(req); err != nil {
		return Request{}, err
	}
	return req, nil
}

// EncodeResponsePDU validates a normal or exception response against its
// request and returns the complete PDU. Exception responses only encode the
// original function code and the exception code.
func EncodeResponsePDU(resp Response, req Request) ([]byte, error) {
	if err := validateRequest(req); err != nil {
		return nil, err
	}
	if resp.ExceptionCode != 0 {
		return EncodeExceptionPDU(req.Function, resp.ExceptionCode), nil
	}
	if resp.Function != 0 && resp.Function != req.Function {
		return nil, fmt.Errorf("modbus: response function 0x%02x does not match request 0x%02x", resp.Function, req.Function)
	}

	pdu := []byte{byte(req.Function)}
	switch req.Function {
	case FCReadCoils, FCReadDiscreteInputs, FCReadHoldingRegisters, FCReadInputRegisters:
		want := int(req.Quantity) * 2
		bitRead := req.Function == FCReadCoils || req.Function == FCReadDiscreteInputs
		if bitRead {
			want = packedBitBytes(req.Quantity)
		}
		if len(resp.Data) != want {
			return nil, fmt.Errorf("modbus: read data length %d, want %d", len(resp.Data), want)
		}
		if bitRead && !validBitPadding(resp.Data, req.Quantity) {
			return nil, fmt.Errorf("modbus: nonzero padding in read response")
		}
		pdu = append(pdu, byte(want))
		pdu = append(pdu, resp.Data...)
	default:
		if len(resp.Data) != 4 {
			return nil, fmt.Errorf("modbus: write echo length %d, want 4", len(resp.Data))
		}
		if addr := binary.BigEndian.Uint16(resp.Data[:2]); addr != req.Address {
			return nil, fmt.Errorf("modbus: write echo address %d, want %d", addr, req.Address)
		}
		switch req.Function {
		case FCWriteSingleCoil, FCWriteSingleRegister:
			if !bytes.Equal(resp.Data[2:], req.Data) {
				return nil, fmt.Errorf("modbus: write echo value %x, want %x", resp.Data[2:], req.Data)
			}
		default:
			if quantity := binary.BigEndian.Uint16(resp.Data[2:]); quantity != req.Quantity {
				return nil, fmt.Errorf("modbus: write echo quantity %d, want %d", quantity, req.Quantity)
			}
		}
		pdu = append(pdu, resp.Data...)
	}
	if len(pdu) > maxPDUSize {
		return nil, fmt.Errorf("modbus: response PDU length %d exceeds %d", len(pdu), maxPDUSize)
	}
	return pdu, nil
}

// EncodeExceptionPDU returns a two-byte exception response PDU. code must be a
// nonzero Modbus exception code.
func EncodeExceptionPDU(fc FunctionCode, code uint8) []byte {
	return []byte{byte(fc) | exceptionFlag, code}
}

func functionName(fc FunctionCode) string {
	switch fc {
	case FCReadCoils:
		return "read coils"
	case FCReadDiscreteInputs:
		return "read discrete inputs"
	case FCReadHoldingRegisters:
		return "read holding registers"
	case FCReadInputRegisters:
		return "read input registers"
	case FCWriteSingleCoil:
		return "write single coil"
	case FCWriteSingleRegister:
		return "write single register"
	case FCWriteMultipleCoils:
		return "write multiple coils"
	case FCWriteMultipleRegisters:
		return "write multiple registers"
	default:
		return fmt.Sprintf("function 0x%02x", uint8(fc))
	}
}
