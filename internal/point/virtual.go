package point

import (
	"encoding/json"
	"fmt"
	"go/scanner"
	"go/token"
	"math"
	"math/big"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/EziosWJ/EdgeLink/internal/config"
)

type virtualPoint struct {
	key          pointKey
	dependencies map[pointKey]struct{}
	expression   expression
	parseErr     error
	isExpression bool
}

// SetVirtualPoint commits a typed engineering value and its affected virtual
// dependents. An identical good value produces no batch.
func (s *Store) SetVirtualPoint(deviceID, pointID string, value any, at time.Time) ([]PointValue, error) {
	key := pointKey{deviceID, pointID}
	if _, ok := s.virtualKeys[key]; !ok {
		return nil, fmt.Errorf("point %s.%s is not a registered virtual point", deviceID, pointID)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.values[key]
	eng, err := virtualValue(current.DataType, value)
	if err != nil {
		return nil, fmt.Errorf("virtual point %s.%s: %w", deviceID, pointID, err)
	}
	if current.Quality == QualityGood && current.EngValue == eng {
		return nil, nil
	}
	committed := s.commit(key, PointValue{EngValue: eng, Quality: QualityGood, SampledAt: at})
	return s.refreshVirtual([]PointValue{committed}, &at, false), nil
}

func newVirtualPoint(key pointKey, p config.VirtualPoint) virtualPoint {
	v := virtualPoint{key: key, dependencies: make(map[pointKey]struct{}, len(p.DependsOn))}
	for _, reference := range p.DependsOn {
		v.dependencies[referenceKey(key.device, reference)] = struct{}{}
	}
	if p.Source == "expression" || (p.Source == "" && p.Expression != "") {
		v.isExpression = true
		v.expression, v.parseErr = parseExpression(v.quoteHyphenatedReferences(p.Expression))
	}
	return v
}

// quoteHyphenatedReferences uses the same local and qualified names as eval.
// A contiguous match uses the longest declared name. Whitespace around a
// hyphen leaves it available as a subtraction operator.
func (v virtualPoint) quoteHyphenatedReferences(source string) string {
	references := make(map[string][]string)
	addReference := func(name string) {
		if strings.ContainsRune(name, '-') {
			prefix := name[:strings.IndexAny(name, "-.")]
			references[prefix] = append(references[prefix], name)
		}
	}
	for key := range v.dependencies {
		addReference(key.device + "." + key.point)
		if key.device == v.key.device {
			addReference(key.point)
		}
	}
	if len(references) == 0 {
		return source
	}

	// Scan Go tokens to skip literals and comments and avoid starting a match
	// at the point segment of an existing qualified reference.
	file := token.NewFileSet().AddFile("", -1, len(source))
	var lexer scanner.Scanner
	lexer.Init(file, []byte(source), nil, 0)
	var rewritten strings.Builder
	var previous token.Token
	end := 0
	for pos, kind, spelling := lexer.Scan(); kind != token.EOF; pos, kind, spelling = lexer.Scan() {
		start := file.Offset(pos)
		canStart := start >= end && previous != token.PERIOD && (kind == token.IDENT || kind.IsKeyword())
		previous = kind
		if !canStart {
			continue
		}
		var match string
		for _, name := range references[spelling] {
			if len(name) <= len(match) || !strings.HasPrefix(source[start:], name) {
				continue
			}
			following, _ := utf8.DecodeRuneInString(source[start+len(name):])
			if following != '.' && following != '_' && !unicode.IsLetter(following) && !unicode.IsDigit(following) {
				match = name
			}
		}
		if match != "" {
			rewritten.WriteString(source[end:start])
			rewritten.WriteString("point(")
			rewritten.WriteString(strconv.Quote(match))
			rewritten.WriteByte(')')
			end = start + len(match)
		}
	}
	if end == 0 {
		return source
	}
	rewritten.WriteString(source[end:])
	return rewritten.String()
}

func referenceKey(device, reference string) pointKey {
	if target, point, qualified := strings.Cut(reference, "."); qualified {
		return pointKey{target, point}
	}
	return pointKey{device, reference}
}

func orderVirtualPoints(points []virtualPoint, values map[pointKey]PointValue) ([]virtualPoint, error) {
	indices := make(map[pointKey]int, len(points))
	for i, point := range points {
		indices[point.key] = i
	}
	incoming := make([]int, len(points))
	dependents := make([][]int, len(points))
	ready := make([]int, 0, len(points))
	for i, point := range points {
		for dependency := range point.dependencies {
			if _, exists := values[dependency]; !exists {
				return nil, fmt.Errorf("virtual point %s.%s depends on unknown point %s.%s",
					point.key.device, point.key.point, dependency.device, dependency.point)
			}
			if parent, isVirtual := indices[dependency]; isVirtual {
				incoming[i]++
				dependents[parent] = append(dependents[parent], i)
			}
		}
		if incoming[i] == 0 {
			ready = append(ready, i)
		}
	}
	ordered := make([]virtualPoint, 0, len(points))
	for next := 0; next < len(ready); next++ {
		i := ready[next]
		ordered = append(ordered, points[i])
		for _, dependent := range dependents[i] {
			incoming[dependent]--
			if incoming[dependent] == 0 {
				ready = append(ready, dependent)
			}
		}
	}
	if len(ordered) != len(points) {
		return nil, fmt.Errorf("virtual point dependencies contain a cycle")
	}
	return ordered, nil
}

// refreshVirtual runs during a locked commit or before a new store is shared.
// A nil sampledAt applies quality changes while preserving existing samples.
func (s *Store) refreshVirtual(batch []PointValue, sampledAt *time.Time, initialize bool) []PointValue {
	if len(s.virtual) == 0 || (len(batch) == 0 && !initialize) {
		return batch
	}
	changed := make(map[pointKey]struct{}, len(batch))
	for _, value := range batch {
		changed[pointKey{value.DeviceID, value.PointID}] = struct{}{}
	}
	for _, node := range s.virtual {
		affected := initialize && len(node.dependencies) == 0
		quality := QualityGood
		for dependency := range node.dependencies {
			if _, updated := changed[dependency]; updated {
				affected = true
			}
			upstream := s.values[dependency].Quality
			if qualityRank(upstream) > qualityRank(quality) {
				quality = upstream
			}
		}
		if !affected || !node.isExpression {
			continue
		}
		current := s.values[node.key]
		if quality == QualityInit && current.Quality == QualityInit {
			continue
		}
		value := current
		if sampledAt == nil {
			if quality == current.Quality {
				continue
			}
			value.Quality = quality
		} else {
			value = PointValue{Quality: quality, SampledAt: *sampledAt}
		}
		if sampledAt != nil && quality == QualityGood {
			eng, err := node.eval(s.values, current.DataType)
			if err != nil {
				value.Quality = QualityInvalid
			} else {
				value.EngValue = eng
			}
		}
		batch = append(batch, s.commit(node.key, value))
		changed[node.key] = struct{}{}
	}
	return batch
}

func qualityRank(q Quality) int {
	switch q {
	case QualityBadComm:
		return 5
	case QualityInvalid:
		return 4
	case QualityStale:
		return 3
	case QualityPaused:
		return 2
	case QualityInit:
		return 1
	default:
		return 0
	}
}

func (v virtualPoint) eval(values map[pointKey]PointValue, dataType string) (any, error) {
	if v.parseErr != nil {
		return nil, v.parseErr
	}
	result, err := v.expression.eval(func(name string) (any, error) {
		key := referenceKey(v.key.device, name)
		if _, declared := v.dependencies[key]; !declared {
			return nil, fmt.Errorf("undeclared point reference %q", name)
		}
		return values[key].EngValue, nil
	})
	if err != nil {
		return nil, err
	}
	return virtualValue(dataType, result)
}

func virtualValue(dataType string, value any) (any, error) {
	if n, ok := value.(json.Number); ok {
		switch dataType {
		case "float32", "float64":
			if f, err := n.Float64(); err == nil {
				return virtualValue(dataType, f)
			}
		case "int16", "int32", "int64", "uint16", "uint32", "uint64":
			if r, ok := new(big.Rat).SetString(string(n)); ok && r.IsInt() {
				if v, ok := virtualInteger(dataType, r.Num()); ok {
					return v, nil
				}
			}
		}
	}
	switch dataType {
	case "bool":
		if v, ok := value.(bool); ok {
			return v, nil
		}
	case "string":
		if v, ok := value.(string); ok {
			return v, nil
		}
	case "float32":
		if v, ok := number(value); ok && math.Abs(v) <= math.MaxFloat32 {
			return float32(v), nil
		}
	case "float64":
		if v, ok := number(value); ok {
			return v, nil
		}
	case "int16", "int32", "int64", "uint16", "uint32", "uint64":
		if n := exactNumber(value); n != nil && n.IsInt() {
			if v, ok := virtualInteger(dataType, n.Num()); ok {
				return v, nil
			}
		}
	}
	return nil, fmt.Errorf("value %v does not fit %s", value, dataType)
}

func virtualInteger(dataType string, n *big.Int) (any, bool) {
	if dataType[0] == 'u' {
		if !n.IsUint64() {
			return nil, false
		}
		v := n.Uint64()
		switch dataType {
		case "uint16":
			return uint16(v), v <= math.MaxUint16
		case "uint32":
			return uint32(v), v <= math.MaxUint32
		case "uint64":
			return v, true
		}
	}
	if !n.IsInt64() {
		return nil, false
	}
	v := n.Int64()
	switch dataType {
	case "int16":
		return int16(v), v >= math.MinInt16 && v <= math.MaxInt16
	case "int32":
		return int32(v), v >= math.MinInt32 && v <= math.MaxInt32
	case "int64":
		return v, true
	}
	return nil, false
}
