// Package point decodes Modbus samples and maintains the realtime point snapshot.
package point

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strings"
	"unicode/utf8"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
)

type decoder struct {
	dataType     string
	position     int
	width        int // Register payload width in bytes, including string padding.
	bitRead      bool
	bit          uint
	byteLen      int
	swapByte     bool
	swapWord     bool
	scale        float64
	offset       float64
	formula      expression
	minValid     *big.Rat
	maxValid     *big.Rat
	transformErr error
}

// Decode extracts a point from the wire-order read payload for task. If a
// transformation or bound fails, the return values retain any usable raw and
// engineering values obtained before that failure.
func Decode(p config.Point, task config.Task, payload []byte) (raw, eng any, err error) {
	d, err := newDecoder(p, task)
	if err != nil {
		return nil, nil, err
	}
	return d.decode(payload)
}

func newDecoder(p config.Point, task config.Task) (decoder, error) {
	if task.StartAddress < 0 || task.StartAddress >= 1<<16 ||
		task.Quantity <= 0 || task.Quantity > (1<<16)-task.StartAddress ||
		p.Address < task.StartAddress || p.Address >= task.StartAddress+task.Quantity {
		return decoder{}, fmt.Errorf("point address is outside task %q", task.ID)
	}
	d := decoder{
		dataType: p.DataType, position: p.Address - task.StartAddress,
		scale: 1, offset: p.Offset,
	}
	if p.Scale != nil {
		d.scale = *p.Scale
	}
	switch task.FunctionCode {
	case int(modbus.FCReadCoils), int(modbus.FCReadDiscreteInputs):
		if p.DataType != "bool" || p.BitOffset != nil {
			return decoder{}, fmt.Errorf("bit reads require bool points without bit_offset")
		}
		d.bitRead = true
	case int(modbus.FCReadHoldingRegisters), int(modbus.FCReadInputRegisters):
		if err := d.registerLayout(p, task.Quantity-d.position); err != nil {
			return decoder{}, err
		}
	default:
		return decoder{}, fmt.Errorf("unsupported read function %d", task.FunctionCode)
	}
	d.transformErr = d.prepareTransform(p)
	return d, nil
}

func (d *decoder) prepareTransform(p config.Point) error {
	var err error
	if p.Formula != "" {
		d.formula, err = parseExpression(p.Formula)
		if err != nil {
			return err
		}
	}
	d.minValid, err = parseBound(p.MinValid)
	if err != nil {
		return fmt.Errorf("min_valid: %w", err)
	}
	d.maxValid, err = parseBound(p.MaxValid)
	if err != nil {
		return fmt.Errorf("max_valid: %w", err)
	}
	if d.minValid != nil && d.maxValid != nil && d.minValid.Cmp(d.maxValid) > 0 {
		return fmt.Errorf("min_valid exceeds max_valid")
	}
	return nil
}

func (d *decoder) registerLayout(p config.Point, available int) error {
	switch p.DataType {
	case "bool", "int16", "uint16":
		d.width = 2
	case "int32", "uint32", "float32":
		d.width = 4
	case "int64", "uint64", "float64":
		d.width = 8
	case "string":
		if p.ByteLen <= 0 || p.ByteLen > 2*available {
			return fmt.Errorf("string byte_len is outside the task range")
		}
		d.byteLen = p.ByteLen
		d.width = p.ByteLen + p.ByteLen%2
		d.swapByte = p.StringSwapBytes
	default:
		return fmt.Errorf("unsupported data type %q", p.DataType)
	}
	if d.width/2 > available {
		return fmt.Errorf("point width exceeds the task range")
	}
	if p.BitOffset != nil {
		if p.DataType != "bool" || *p.BitOffset < 0 || *p.BitOffset > 15 {
			return fmt.Errorf("bit_offset requires a register bool and must be in 0..15")
		}
		d.bit = uint(*p.BitOffset)
	}
	if p.DataType == "bool" || p.DataType == "string" {
		return nil
	}
	switch p.ByteOrder {
	case "", "ABCD":
	case "CDAB":
		d.swapWord = true
	case "BADC":
		d.swapByte = true
	case "DCBA":
		d.swapByte, d.swapWord = true, true
	default:
		return fmt.Errorf("unsupported byte order %q", p.ByteOrder)
	}
	return nil
}

func (d decoder) decode(payload []byte) (raw, eng any, err error) {
	raw, err = d.rawValue(payload)
	if err != nil {
		return nil, nil, err
	}
	if d.transformErr != nil {
		return raw, nil, d.transformErr
	}

	eng = raw
	if d.scale != 1 || d.offset != 0 {
		v, ok := number(eng)
		if !ok {
			return raw, nil, fmt.Errorf("scaling requires a finite number")
		}
		scaled, err := finite(v*d.scale + d.offset)
		if err != nil {
			return raw, nil, err
		}
		eng = scaled
	}
	if d.formula.root != nil {
		if _, ok := number(eng); !ok {
			return raw, nil, fmt.Errorf("formulas require numeric point values")
		}
		value, err := d.formula.eval(func(name string) (any, error) {
			if name == "x" {
				return eng, nil
			}
			return nil, fmt.Errorf("unknown variable %q", name)
		})
		if err != nil {
			return raw, nil, err
		}
		if _, ok := number(value); !ok {
			return raw, nil, fmt.Errorf("formula must produce a finite number")
		}
		eng = value
	}
	if err := d.checkBounds(eng); err != nil {
		return raw, eng, err
	}
	return raw, eng, nil
}

func (d decoder) rawValue(payload []byte) (any, error) {
	if d.bitRead {
		if d.position/8 >= len(payload) {
			return nil, fmt.Errorf("bit is outside the read payload")
		}
		return payload[d.position/8]&(1<<uint(d.position%8)) != 0, nil
	}
	start := 2 * d.position
	if start+d.width > len(payload) {
		return nil, fmt.Errorf("registers are outside the read payload")
	}
	wire := payload[start : start+d.width]
	if d.dataType == "bool" {
		return (binary.BigEndian.Uint16(wire)>>d.bit)&1 != 0, nil
	}
	if d.dataType == "string" {
		if d.swapByte {
			swapped := make([]byte, d.width)
			for i, b := range wire {
				swapped[i^1] = b
			}
			wire = swapped
		}
		value := strings.TrimRight(string(wire[:d.byteLen]), "\x00 ")
		if !utf8.ValidString(value) {
			return nil, fmt.Errorf("string registers contain invalid UTF-8")
		}
		return value, nil
	}

	var value uint64
	for i := 0; i < d.width; i += 2 {
		word := i
		if d.swapWord {
			word = d.width - 2 - i
		}
		a, b := wire[word], wire[word+1]
		if d.swapByte {
			a, b = b, a
		}
		value = value<<16 | uint64(a)<<8 | uint64(b)
	}
	switch d.dataType {
	case "int16":
		return int16(value), nil
	case "uint16":
		return uint16(value), nil
	case "int32":
		return int32(value), nil
	case "uint32":
		return uint32(value), nil
	case "int64":
		return int64(value), nil
	case "uint64":
		return value, nil
	case "float32":
		v := math.Float32frombits(uint32(value))
		if _, err := finite(float64(v)); err != nil {
			return nil, err
		}
		return v, nil
	case "float64":
		v := math.Float64frombits(value)
		if _, err := finite(v); err != nil {
			return nil, err
		}
		return v, nil
	}
	return nil, fmt.Errorf("unsupported data type %q", d.dataType)
}

func parseBound(raw json.RawMessage) (*big.Rat, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var n json.Number
	if err := json.Unmarshal(raw, &n); err != nil {
		return nil, err
	}
	if n == "" { // JSON null is an omitted bound.
		return nil, nil
	}
	r, ok := new(big.Rat).SetString(n.String())
	if !ok {
		return nil, fmt.Errorf("invalid numeric bound %q", n)
	}
	return r, nil
}

func (d decoder) checkBounds(value any) error {
	if d.minValid == nil && d.maxValid == nil {
		return nil
	}

	switch v := value.(type) {
	case float32:
		// Round bounds to the engineering type so that the same decimal text
		// parsed as a single-precision value compares equal at the limit.
		if d.minValid != nil {
			minimum, _ := d.minValid.Float32()
			if v < minimum {
				return fmt.Errorf("engineering value below min_valid")
			}
		}
		if d.maxValid != nil {
			maximum, _ := d.maxValid.Float32()
			if v > maximum {
				return fmt.Errorf("engineering value above max_valid")
			}
		}
	case float64:
		if d.minValid != nil {
			minimum, _ := d.minValid.Float64()
			if v < minimum {
				return fmt.Errorf("engineering value below min_valid")
			}
		}
		if d.maxValid != nil {
			maximum, _ := d.maxValid.Float64()
			if v > maximum {
				return fmt.Errorf("engineering value above max_valid")
			}
		}
	default:
		n := exactNumber(value)
		if n == nil {
			return fmt.Errorf("bounds require a numeric point value")
		}
		if d.minValid != nil && n.Cmp(d.minValid) < 0 {
			return fmt.Errorf("engineering value below min_valid")
		}
		if d.maxValid != nil && n.Cmp(d.maxValid) > 0 {
			return fmt.Errorf("engineering value above max_valid")
		}
	}
	return nil
}
