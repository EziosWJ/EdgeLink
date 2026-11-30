package modbus

import (
	"encoding/binary"
	"fmt"
)

const (
	rtuOverhead    = 3 // Slave ID and CRC.
	mbapPrefixSize = 6 // Transaction ID, protocol ID and length.
	maxMBAPLength  = 1 + maxPDUSize
)

// EncodeRTU frames a request as an RTU ADU.
func EncodeRTU(req Request) ([]byte, error) {
	pdu, err := EncodePDU(req)
	if err != nil {
		return nil, err
	}
	frame := make([]byte, 1, len(pdu)+rtuOverhead)
	frame[0] = req.SlaveID
	frame = append(frame, pdu...)
	return binary.LittleEndian.AppendUint16(frame, CRC16(frame)), nil
}

// DecodeRTU validates and decodes one complete RTU response ADU.
func DecodeRTU(frame []byte, req Request) (Response, error) {
	if len(frame) < rtuOverhead+2 || len(frame) > rtuOverhead+maxPDUSize {
		return Response{}, fmt.Errorf("modbus: invalid RTU frame length %d", len(frame))
	}
	if err := matchSlaveID(frame[0], req.SlaveID); err != nil {
		return Response{}, err
	}
	end := len(frame) - 2
	if CRC16(frame[:end]) != binary.LittleEndian.Uint16(frame[end:]) {
		return Response{}, ErrCRC
	}
	return DecodePDU(frame[1:end], req)
}

// EncodeMBAP frames a request as a Modbus TCP ADU using txID.
func EncodeMBAP(req Request, txID uint16) ([]byte, error) {
	pdu, err := EncodePDU(req)
	if err != nil {
		return nil, err
	}

	frame := make([]byte, mbapPrefixSize+1+len(pdu))
	binary.BigEndian.PutUint16(frame[:2], txID)
	binary.BigEndian.PutUint16(frame[4:6], uint16(1+len(pdu)))
	frame[6] = req.SlaveID
	copy(frame[7:], pdu)
	return frame, nil
}

// DecodeMBAP validates and decodes one complete Modbus TCP response ADU.
func DecodeMBAP(frame []byte, req Request, txID uint16) (Response, error) {
	if len(frame) < mbapPrefixSize {
		return Response{}, fmt.Errorf("modbus: invalid MBAP header length %d", len(frame))
	}
	if protoID := binary.BigEndian.Uint16(frame[2:4]); protoID != 0 {
		return Response{}, fmt.Errorf("modbus: MBAP protocol ID %d, want 0", protoID)
	}
	length := int(binary.BigEndian.Uint16(frame[4:6]))
	if length < 2 || length > maxMBAPLength || length != len(frame)-mbapPrefixSize {
		return Response{}, fmt.Errorf("modbus: invalid MBAP length %d for %d body bytes", length, len(frame)-mbapPrefixSize)
	}
	if gotID := binary.BigEndian.Uint16(frame[:2]); gotID != txID {
		return Response{}, fmt.Errorf("modbus: MBAP transaction ID %d, want %d", gotID, txID)
	}
	if err := matchSlaveID(frame[6], req.SlaveID); err != nil {
		return Response{}, err
	}
	return DecodePDU(frame[7:], req)
}

func validateSlaveID(id uint8) error {
	if id == 0 {
		return fmt.Errorf("%w: 0 is broadcast and is disabled", ErrInvalidSlaveID)
	}
	if id > 247 {
		return fmt.Errorf("%w: got %d", ErrInvalidSlaveID, id)
	}
	return nil
}

func matchSlaveID(got, want uint8) error {
	if err := validateSlaveID(want); err != nil {
		return err
	}
	if err := validateSlaveID(got); err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("modbus: slave ID mismatch: got %d, want %d", got, want)
	}
	return nil
}
