package modbus

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

const (
	maxPDUSize    = 253
	exceptionFlag = 0x80
)

// EncodePDU encodes the function code and request payload.
func EncodePDU(req Request) ([]byte, error) {
	if err := validateRequest(req); err != nil {
		return nil, err
	}

	pdu := []byte{byte(req.Function), byte(req.Address >> 8), byte(req.Address)}
	switch req.Function {
	case FCWriteSingleCoil, FCWriteSingleRegister:
		return append(pdu, req.Data...), nil
	case FCWriteMultipleCoils, FCWriteMultipleRegisters:
		pdu = binary.BigEndian.AppendUint16(pdu, req.Quantity)
		pdu = append(pdu, byte(len(req.Data)))
		return append(pdu, req.Data...), nil
	default:
		return binary.BigEndian.AppendUint16(pdu, req.Quantity), nil
	}
}

// DecodePDU decodes a complete response PDU and checks it against the request.
// A valid slave exception is returned as a Response with ExceptionCode set.
func DecodePDU(pdu []byte, req Request) (Response, error) {
	if err := validateRequest(req); err != nil {
		return Response{}, err
	}
	if len(pdu) < 2 || len(pdu) > maxPDUSize {
		return Response{}, fmt.Errorf("modbus: invalid response PDU length %d", len(pdu))
	}

	response := Response{SlaveID: req.SlaveID, Function: req.Function}
	fc := FunctionCode(pdu[0])
	if fc == req.Function|exceptionFlag {
		if len(pdu) != 2 || pdu[1] == 0 {
			return Response{}, fmt.Errorf("modbus: invalid exception response %x", pdu)
		}
		response.ExceptionCode = pdu[1]
		return response, nil
	}
	if fc != req.Function {
		return Response{}, fmt.Errorf("modbus: function code mismatch: got 0x%02x, want 0x%02x", fc, req.Function)
	}

	var data []byte
	switch fc {
	case FCReadCoils, FCReadDiscreteInputs, FCReadHoldingRegisters, FCReadInputRegisters:
		data = pdu[2:]
		want := int(req.Quantity) * 2
		bitRead := fc == FCReadCoils || fc == FCReadDiscreteInputs
		if bitRead {
			want = packedBitBytes(req.Quantity)
		}
		if int(pdu[1]) != want || len(data) != want {
			return Response{}, fmt.Errorf("modbus: read byte count: declared %d, got %d, want %d", pdu[1], len(data), want)
		}
		if bitRead && !validBitPadding(data, req.Quantity) {
			return Response{}, fmt.Errorf("modbus: nonzero padding in read response")
		}
	default:
		data = pdu[1:]
		if len(data) != 4 {
			return Response{}, fmt.Errorf("modbus: invalid write echo length %d, want 4", len(data))
		}
		if addr := binary.BigEndian.Uint16(data[:2]); addr != req.Address {
			return Response{}, fmt.Errorf("modbus: write echo address %d, want %d", addr, req.Address)
		}
		switch fc {
		case FCWriteSingleCoil, FCWriteSingleRegister:
			if !bytes.Equal(data[2:], req.Data) {
				return Response{}, fmt.Errorf("modbus: write echo value %x, want %x", data[2:], req.Data)
			}
		default:
			if quantity := binary.BigEndian.Uint16(data[2:]); quantity != req.Quantity {
				return Response{}, fmt.Errorf("modbus: write echo quantity %d, want %d", quantity, req.Quantity)
			}
		}
	}
	response.Data = bytes.Clone(data)
	return response, nil
}

func validateRequest(req Request) error {
	if err := validateSlaveID(req.SlaveID); err != nil {
		return err
	}

	minQuantity := uint16(1)
	var maxQuantity uint16
	var dataSize int
	switch req.Function {
	case FCReadCoils, FCReadDiscreteInputs:
		maxQuantity = 2000
	case FCReadHoldingRegisters, FCReadInputRegisters:
		maxQuantity = 125
	case FCWriteSingleCoil, FCWriteSingleRegister:
		minQuantity, maxQuantity = 0, 1
		dataSize = 2
	case FCWriteMultipleCoils:
		maxQuantity = 1968
		dataSize = packedBitBytes(req.Quantity)
	case FCWriteMultipleRegisters:
		maxQuantity = 123
		dataSize = int(req.Quantity) * 2
	default:
		return fmt.Errorf("modbus: unsupported function code 0x%02x", req.Function)
	}
	if req.Quantity < minQuantity || req.Quantity > maxQuantity {
		return fmt.Errorf("modbus: quantity %d outside %d..%d for function 0x%02x",
			req.Quantity, minQuantity, maxQuantity, req.Function)
	}
	if uint32(req.Address)+uint32(req.Quantity) > 1<<16 {
		return fmt.Errorf("modbus: address range exceeds 0xffff: start %d, quantity %d", req.Address, req.Quantity)
	}
	if len(req.Data) != dataSize {
		return fmt.Errorf("modbus: request data length %d, want %d", len(req.Data), dataSize)
	}
	switch req.Function {
	case FCWriteSingleCoil:
		if value := binary.BigEndian.Uint16(req.Data); value != 0 && value != 0xff00 {
			return fmt.Errorf("modbus: invalid single coil value 0x%04x, want 0x0000 or 0xff00", value)
		}
	case FCWriteMultipleCoils:
		if !validBitPadding(req.Data, req.Quantity) {
			return fmt.Errorf("modbus: nonzero padding in coil write data")
		}
	}
	return nil
}

func packedBitBytes(quantity uint16) int {
	return (int(quantity) + 7) / 8
}

// validBitPadding expects the data length to have been checked already.
func validBitPadding(data []byte, quantity uint16) bool {
	usedBits := quantity % 8
	return usedBits == 0 || data[len(data)-1]>>usedBits == 0
}
