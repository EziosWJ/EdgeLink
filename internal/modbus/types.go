// Package modbus implements the EdgeLink Modbus request and response codecs.
package modbus

import (
	"errors"
	"time"
)

type FunctionCode uint8

const (
	FCReadCoils              FunctionCode = 0x01
	FCReadDiscreteInputs     FunctionCode = 0x02
	FCReadHoldingRegisters   FunctionCode = 0x03
	FCReadInputRegisters     FunctionCode = 0x04
	FCWriteSingleCoil        FunctionCode = 0x05
	FCWriteSingleRegister    FunctionCode = 0x06
	FCWriteMultipleCoils     FunctionCode = 0x0F
	FCWriteMultipleRegisters FunctionCode = 0x10
)

var (
	// ErrInvalidSlaveID indicates an address outside the allowed range of 1 to 247.
	ErrInvalidSlaveID = errors.New("modbus: SlaveID must be in 1..247")
	// ErrCRC indicates an incorrect RTU checksum.
	ErrCRC = errors.New("modbus: RTU CRC mismatch")
)

type Request struct {
	SlaveID  uint8
	Function FunctionCode
	Address  uint16 // Zero-based address.
	Quantity uint16 // For single writes, 0 and 1 both encode one item.
	Data     []byte // Wire-order data for writes.
}

type Response struct {
	SlaveID       uint8
	Function      FunctionCode // Original function code, including for exception responses.
	ExceptionCode uint8        // Nonzero for a slave exception.
	Data          []byte       // Read payload or the four-byte write echo.
}

// TransactionResult contains the decoded response and diagnostics metadata.
type TransactionResult struct {
	Response Response
	RawTX    []byte
	RawRX    []byte
	Duration time.Duration
	Err      error

	// MayHaveSent is independent of frame encoding and includes partial writes.
	MayHaveSent bool
}
