package rule

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"reflect"
	"strconv"
	"strings"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

type pointRef struct{ device, id string }

func resolvePoint(device, name string) (pointRef, error) {
	if d, id, qualified := strings.Cut(name, "."); qualified {
		device, name = d, id
	}
	if device == "" || name == "" || strings.Contains(name, ".") {
		return pointRef{}, fmt.Errorf("invalid point reference %q", name)
	}
	return pointRef{device, name}, nil
}

type condition struct {
	op           string
	children     []condition
	point        pointRef
	value        any
	allowNonGood bool
}

func compileCondition(source config.Condition, device string, refs map[pointRef]struct{}) (condition, error) {
	c := condition{op: source.Op}
	switch c.op {
	case "and", "or", "not":
		if len(source.Children) == 0 || (c.op == "not" && len(source.Children) != 1) {
			return c, fmt.Errorf("%s has invalid child count %d", c.op, len(source.Children))
		}
		for i, child := range source.Children {
			compiled, err := compileCondition(child, device, refs)
			if err != nil {
				return c, fmt.Errorf("%s child %d: %w", c.op, i, err)
			}
			c.children = append(c.children, compiled)
		}
		return c, nil
	case "eq", "ne", "gt", "gte", "lt", "lte", "quality_is", "changed", "rising_edge", "falling_edge":
	default:
		return c, fmt.Errorf("unknown condition operator %q", c.op)
	}
	if len(source.Children) != 0 {
		return c, fmt.Errorf("%s does not accept children", c.op)
	}
	ref, err := resolvePoint(device, source.Point)
	if err != nil {
		return c, err
	}
	c.point = ref
	c.allowNonGood = source.AllowNonGood || (source.RequireGoodQuality != nil && !*source.RequireGoodQuality)
	refs[ref] = struct{}{}

	switch c.op {
	case "changed", "rising_edge", "falling_edge":
		return c, nil
	case "quality_is":
		var q point.Quality
		if err := json.Unmarshal(source.Value, &q); err != nil {
			return c, fmt.Errorf("quality_is requires a quality string: %w", err)
		}
		switch q {
		case point.QualityInit, point.QualityGood, point.QualityBadComm, point.QualityInvalid, point.QualityStale, point.QualityPaused:
			c.value = q
		default:
			return c, fmt.Errorf("unknown point quality %q", q)
		}
	default:
		c.value, err = decodeScalar(source.Value)
		if err != nil {
			return c, fmt.Errorf("%s value: %w", c.op, err)
		}
		if n, ok := c.value.(json.Number); ok {
			value := asNumber(n)
			if value == nil {
				return c, fmt.Errorf("invalid numeric literal %q", n)
			}
			c.value = value
		}
	}
	return c, nil
}

func decodeScalar(raw json.RawMessage) (any, error) {
	if !json.Valid(raw) {
		return nil, fmt.Errorf("expected a JSON number, boolean, or string")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var value any
	if err := d.Decode(&value); err != nil {
		return nil, err
	}
	switch value.(type) {
	case json.Number, bool, string:
		return value, nil
	default:
		return nil, fmt.Errorf("expected a JSON number, boolean, or string")
	}
}

type evaluation struct {
	latest   map[pointRef]point.PointValue
	lastGood map[pointRef]any
	updated  map[pointRef]struct{}
}

func (c condition) match(e evaluation) bool {
	switch c.op {
	case "and":
		for _, child := range c.children {
			if !child.match(e) {
				return false
			}
		}
		return true
	case "or":
		for _, child := range c.children {
			if child.match(e) {
				return true
			}
		}
		return false
	case "not":
		return !c.children[0].match(e)
	}

	current, exists := e.latest[c.point]
	if !exists {
		return false
	}
	if c.op == "quality_is" {
		return current.Quality == c.value.(point.Quality)
	}
	if current.Quality != point.QualityGood && !c.allowNonGood {
		return false
	}

	value := current.EngValue
	switch c.op {
	case "changed", "rising_edge", "falling_edge":
		_, updated := e.updated[c.point]
		previous, known := e.lastGood[c.point]
		if !updated || !known {
			return false
		}
		if c.op == "changed" {
			order, comparable := compare(value, previous)
			return comparable && order != 0
		}
		before, beforeOK := edgeState(previous)
		after, afterOK := edgeState(value)
		return beforeOK && afterOK && before != after && (after == (c.op == "rising_edge"))
	default:
		order, comparable := compare(value, c.value)
		if !comparable {
			return false
		}
		switch c.op {
		case "eq":
			return order == 0
		case "ne":
			return order != 0
		case "gt":
			return order > 0
		case "gte":
			return order >= 0
		case "lt":
			return order < 0
		case "lte":
			return order <= 0
		}
	}
	return false
}

func edgeState(value any) (bool, bool) {
	if b, ok := value.(bool); ok {
		return b, true
	}
	if n := asNumber(value); n != nil {
		return n.Sign() != 0, true
	}
	return false, false
}

func compare(left, right any) (int, bool) {
	switch l := left.(type) {
	case string:
		r, ok := right.(string)
		return strings.Compare(l, r), ok
	case bool:
		r, ok := right.(bool)
		switch {
		case l == r:
			return 0, ok
		case l:
			return 1, ok
		default:
			return -1, ok
		}
	default:
		leftNumber, rightNumber := asNumber(left), asNumber(right)
		if leftNumber != nil && rightNumber != nil {
			return leftNumber.Cmp(rightNumber), true
		}
		return 0, false
	}
}

// Compare integer values exactly and use each float type's round-trip decimal
// representation so a JSON literal can match a sampled floating-point value.
func asNumber(value any) *big.Rat {
	switch v := value.(type) {
	case *big.Rat:
		return v
	case json.Number:
		n, _ := new(big.Rat).SetString(string(v))
		return n
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return new(big.Rat).SetInt64(v.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return new(big.Rat).SetUint64(v.Uint())
	case reflect.Float32, reflect.Float64:
		n, _ := new(big.Rat).SetString(strconv.FormatFloat(v.Float(), 'g', -1, v.Type().Bits()))
		return n
	default:
		return nil
	}
}
