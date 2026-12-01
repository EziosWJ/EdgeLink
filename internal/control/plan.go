package control

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/rule"
)

type step struct {
	id, kind       string
	request        modbus.Request
	timeout        time.Duration
	delay          time.Duration
	confirmWindow  time.Duration
	confirmRetries int
	readWindow     time.Duration
	readRetries    int
	readFields     []config.Point
	dataType       string
	expected       any
	condition      []rule.SnapshotCondition
}

func bindParams(spec []config.ControlParam, supplied map[string]any) (map[string]any, json.RawMessage, error) {
	if supplied == nil {
		supplied = map[string]any{}
	}
	raw, err := json.Marshal(supplied)
	if err != nil {
		return nil, nil, err
	}
	var params map[string]any
	if err := decodeJSON(raw, &params); err != nil {
		return nil, nil, err
	}
	declared := make(map[string]bool, len(spec))
	for _, param := range spec {
		declared[param.Name] = true
		value, ok := params[param.Name]
		if !ok {
			if param.Required {
				return nil, raw, fmt.Errorf("missing parameter %q", param.Name)
			}
			continue
		}
		paramType, array := strings.CutSuffix(param.Type, "[]")
		values := []any{value}
		if array {
			var ok bool
			values, ok = value.([]any)
			if !ok || len(values) == 0 {
				return nil, raw, fmt.Errorf("parameter %q requires a nonempty array", param.Name)
			}
		}
		if err := validateParamValues(param, paramType, values); err != nil {
			return nil, raw, fmt.Errorf("parameter %q: %w", param.Name, err)
		}
	}
	for name := range params {
		if !declared[name] {
			return nil, raw, fmt.Errorf("unexpected parameter %q", name)
		}
	}
	return params, raw, nil
}

func validateParamValues(param config.ControlParam, dataType string, values []any) error {
	lower, err := numberBound(param.Min)
	if err != nil {
		return fmt.Errorf("min: %w", err)
	}
	upper, err := numberBound(param.Max)
	if err != nil {
		return fmt.Errorf("max: %w", err)
	}
	if lower != nil && upper != nil && lower.Cmp(upper) > 0 {
		return fmt.Errorf("min exceeds max")
	}
	for _, value := range values {
		switch dataType {
		case "bool":
			if _, ok := value.(bool); !ok {
				return fmt.Errorf("expected bool")
			}
		case "string":
			if _, ok := value.(string); !ok {
				return fmt.Errorf("expected string")
			}
		default:
			if _, _, err := encodeScalar(dataType, value); err != nil {
				return err
			}
		}
		if lower != nil || upper != nil {
			n, ok := value.(json.Number)
			if !ok {
				return fmt.Errorf("bounds require a numeric parameter")
			}
			rational, err := numericValue(n)
			if err != nil {
				return err
			}
			if (lower != nil && rational.Cmp(lower) < 0) || (upper != nil && rational.Cmp(upper) > 0) {
				return fmt.Errorf("value %s is outside the configured bounds", n)
			}
		}
	}
	return nil
}

func numberBound(raw json.RawMessage) (*big.Rat, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var value any
	if err := decodeJSON(raw, &value); err != nil {
		return nil, err
	}
	n, ok := value.(json.Number)
	if !ok {
		return nil, fmt.Errorf("expected a JSON number")
	}
	return numericValue(n)
}

func decodeJSON(raw []byte, value any) error {
	if !json.Valid(raw) {
		return fmt.Errorf("expected valid JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	return decoder.Decode(value)
}

func resolveExpr(expr string, params map[string]any) (any, error) {
	expr = strings.TrimSpace(expr)
	if name, ref := strings.CutPrefix(expr, "params."); ref {
		if value, ok := params[name]; ok {
			return value, nil
		}
		return nil, fmt.Errorf("parameter %q is missing", name)
	}
	var value any
	if err := decodeJSON([]byte(expr), &value); err != nil {
		return nil, fmt.Errorf("expected a JSON literal or params.<name>: %w", err)
	}
	return value, nil
}

func compileSteps(device string, slaveID uint8, source []config.ControlStep, params map[string]any) ([]step, error) {
	compiled := make([]step, 0, len(source))
	for _, input := range source {
		s, err := compileStep(device, slaveID, input, params)
		if err != nil {
			return nil, fmt.Errorf("step %q: %w", input.ID, err)
		}
		compiled = append(compiled, s)
	}
	return compiled, nil
}

func compileStep(device string, slaveID uint8, input config.ControlStep, params map[string]any) (step, error) {
	s := step{id: input.ID, kind: input.Type}
	for _, value := range []int{input.TimeoutMS, input.DelayMS, input.ConfirmWindowMS, input.ReadWindowMS} {
		if value < 0 || int64(value) > math.MaxInt64/int64(time.Millisecond) {
			return s, fmt.Errorf("duration in milliseconds is out of range")
		}
	}
	if input.ConfirmRetries < 0 {
		return s, fmt.Errorf("confirm_retries must be nonnegative")
	}
	s.timeout = time.Duration(input.TimeoutMS) * time.Millisecond
	s.delay = time.Duration(input.DelayMS) * time.Millisecond
	s.confirmWindow = time.Duration(input.ConfirmWindowMS) * time.Millisecond
	s.confirmRetries = input.ConfirmRetries
	switch s.kind {
	case "delay":
		return s, nil
	case "check_point":
		condition := config.Condition{Op: "quality_is", Point: input.Point, Value: json.RawMessage(`"good"`)}
		if input.Condition != nil {
			condition = withDefaultPoint(*input.Condition, input.Point)
		}
		compiled, err := rule.CompileSnapshotCondition(condition, device)
		if err != nil {
			return s, err
		}
		s.condition = []rule.SnapshotCondition{compiled}
		return s, nil
	case "modbus_write", "read_back", "modbus_read":
	default:
		return s, fmt.Errorf("unsupported step type %q", s.kind)
	}
	if input.Address == nil || *input.Address < 0 || *input.Address > math.MaxUint16 {
		return s, fmt.Errorf("address must be in 0..65535")
	}
	if input.FunctionCode < 1 || input.FunctionCode > math.MaxUint8 {
		return s, fmt.Errorf("invalid function code %d", input.FunctionCode)
	}
	s.request = modbus.Request{SlaveID: slaveID, Address: uint16(*input.Address), Function: modbus.FunctionCode(input.FunctionCode)}
	s.dataType = input.DataType
	var err error
	switch s.kind {
	case "modbus_write":
		err = s.compileWrite(input.ValueExpr, params)
	case "read_back":
		err = s.compileRead(input.ExpectedExpr, params)
	case "modbus_read":
		if (input.FunctionCode != 3 && input.FunctionCode != 4) ||
			input.Quantity < 1 || input.Quantity > 125 || input.Quantity > 1<<16-*input.Address ||
			len(input.ReadFields) == 0 {
			return s, fmt.Errorf("modbus_read requires function 3 or 4, 1..125 registers in range and output fields")
		}
		if input.ReadRetries < 0 || (input.ReadRetries > 0 && input.ReadWindowMS == 0) {
			return s, fmt.Errorf("read retries require a positive read window")
		}
		s.request.Quantity = uint16(input.Quantity)
		s.readFields = input.ReadFields
		s.readRetries = input.ReadRetries
		s.readWindow = time.Duration(input.ReadWindowMS) * time.Millisecond
	}
	if err != nil {
		return s, err
	}
	_, err = modbus.EncodePDU(s.request)
	return s, err
}

func withDefaultPoint(condition config.Condition, point string) config.Condition {
	if condition.Point == "" && len(condition.Children) == 0 {
		condition.Point = point
	}
	if len(condition.Children) != 0 {
		children := make([]config.Condition, len(condition.Children))
		for i, child := range condition.Children {
			children[i] = withDefaultPoint(child, point)
		}
		condition.Children = children
	}
	return condition
}

func (s *step) compileWrite(expr string, params map[string]any) error {
	value, err := resolveExpr(expr, params)
	if err != nil {
		return err
	}
	switch s.request.Function {
	case modbus.FCWriteSingleCoil:
		if s.dataType != "" && s.dataType != "bool" {
			return fmt.Errorf("coil writes require bool data")
		}
		on, err := coilValue(value)
		if err != nil {
			return err
		}
		s.request.Quantity = 1
		s.request.Data = []byte{0, 0}
		if on {
			s.request.Data[0] = 0xff
		}
	case modbus.FCWriteMultipleCoils:
		if s.dataType != "" && s.dataType != "bool" {
			return fmt.Errorf("coil writes require bool data")
		}
		values := scalarList(value)
		if len(values) == 0 || len(values) > 1968 {
			return fmt.Errorf("multiple coil write requires 1..1968 values")
		}
		s.request.Quantity = uint16(len(values))
		s.request.Data = make([]byte, (len(values)+7)/8)
		for i, item := range values {
			on, err := coilValue(item)
			if err != nil {
				return err
			}
			if on {
				s.request.Data[i/8] |= 1 << uint(i%8)
			}
		}
	case modbus.FCWriteSingleRegister, modbus.FCWriteMultipleRegisters:
		if s.dataType == "" {
			s.dataType = "uint16"
		}
		values := scalarList(value)
		if len(values) == 0 || len(values) > 123 {
			return fmt.Errorf("register write requires 1..123 values")
		}
		for _, item := range values {
			data, _, err := encodeScalar(s.dataType, item)
			if err != nil {
				return err
			}
			s.request.Data = append(s.request.Data, data...)
		}
		s.request.Quantity = uint16(len(s.request.Data) / 2)
	default:
		return fmt.Errorf("unsupported write function 0x%02x", s.request.Function)
	}
	return nil
}

func scalarList(value any) []any {
	if values, ok := value.([]any); ok {
		return values
	}
	return []any{value}
}

func (s *step) compileRead(expr string, params map[string]any) error {
	value, err := resolveExpr(expr, params)
	if err != nil {
		return err
	}
	switch s.request.Function {
	case modbus.FCReadCoils, modbus.FCReadDiscreteInputs:
		if s.dataType != "" && s.dataType != "bool" {
			return fmt.Errorf("bit reads require bool data")
		}
		s.dataType = "bool"
		s.request.Quantity = 1
		s.expected, err = coilValue(value)
	case modbus.FCReadHoldingRegisters, modbus.FCReadInputRegisters:
		if s.dataType == "" {
			s.dataType = "uint16"
		}
		var data []byte
		data, s.expected, err = encodeScalar(s.dataType, value)
		s.request.Quantity = uint16(len(data) / 2)
	default:
		return fmt.Errorf("unsupported read function 0x%02x", s.request.Function)
	}
	return err
}

func coilValue(value any) (bool, error) {
	if flag, ok := value.(bool); ok {
		return flag, nil
	}
	if n, ok := value.(json.Number); ok {
		r, err := numericValue(n)
		if err == nil && r.IsInt() && (r.Sign() == 0 || r.Num().Cmp(big.NewInt(1)) == 0) {
			return r.Sign() == 1, nil
		}
	}
	return false, fmt.Errorf("expected bool, 0 or 1")
}

// encodeScalar also returns the corresponding point.Decode raw type for
// read-back comparisons. Registers use canonical big-endian wire order.
func encodeScalar(dataType string, value any) ([]byte, any, error) {
	if dataType == "bool" {
		flag, err := coilValue(value)
		if err != nil {
			return nil, nil, err
		}
		data := []byte{0, 0}
		if flag {
			data[1] = 1
		}
		return data, flag, nil
	}
	n, ok := value.(json.Number)
	if !ok {
		return nil, nil, fmt.Errorf("expected %s number", dataType)
	}
	switch dataType {
	case "float32", "float64":
		bits := 64
		if dataType == "float32" {
			bits = 32
		}
		f, err := strconv.ParseFloat(n.String(), bits)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, nil, fmt.Errorf("value %s is outside %s range", n, dataType)
		}
		if bits == 32 {
			return binary.BigEndian.AppendUint32(nil, math.Float32bits(float32(f))), float32(f), nil
		}
		return binary.BigEndian.AppendUint64(nil, math.Float64bits(f)), f, nil
	case "int16", "uint16", "int32", "uint32", "int64", "uint64":
		return encodeInteger(dataType, n)
	default:
		return nil, nil, fmt.Errorf("unsupported numeric type %q", dataType)
	}
}

func numericValue(value json.Number) (*big.Rat, error) {
	n, ok := new(big.Rat).SetString(value.String())
	if !ok {
		return nil, fmt.Errorf("invalid or out-of-range number %s", value)
	}
	return n, nil
}

func encodeInteger(dataType string, value json.Number) ([]byte, any, error) {
	n, err := numericValue(value)
	if err != nil {
		return nil, nil, err
	}
	if n.IsInt() {
		i, u := n.Num().Int64(), n.Num().Uint64()
		switch dataType {
		case "int16":
			if n.Num().IsInt64() && i >= math.MinInt16 && i <= math.MaxInt16 {
				return binary.BigEndian.AppendUint16(nil, uint16(i)), int16(i), nil
			}
		case "uint16":
			if n.Num().IsUint64() && u <= math.MaxUint16 {
				return binary.BigEndian.AppendUint16(nil, uint16(u)), uint16(u), nil
			}
		case "int32":
			if n.Num().IsInt64() && i >= math.MinInt32 && i <= math.MaxInt32 {
				return binary.BigEndian.AppendUint32(nil, uint32(i)), int32(i), nil
			}
		case "uint32":
			if n.Num().IsUint64() && u <= math.MaxUint32 {
				return binary.BigEndian.AppendUint32(nil, uint32(u)), uint32(u), nil
			}
		case "int64":
			if n.Num().IsInt64() {
				return binary.BigEndian.AppendUint64(nil, uint64(i)), i, nil
			}
		case "uint64":
			if n.Num().IsUint64() {
				return binary.BigEndian.AppendUint64(nil, u), u, nil
			}
		}
	}
	return nil, nil, fmt.Errorf("value %s is outside %s range or is fractional", value, dataType)
}
