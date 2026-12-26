package devicepackage

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
)

type block struct {
	Address int      `json:"address"`
	Access  string   `json:"access"`
	Initial []uint16 `json:"initial"`
	Allowed []uint16 `json:"allowed_values"`
}
type registers map[int]*block

func registerMap(files map[string][]byte) (registers, error) {
	var table struct {
		Fixture string  `json:"fixture"`
		Blocks  []block `json:"blocks"`
	}
	if err := decode(files["simulator/registers.json"], &table); err != nil {
		return nil, err
	}
	regs := registers{}
	for i := range table.Blocks {
		b := &table.Blocks[i]
		for j := range b.Initial {
			addr := b.Address + j
			if addr > 65535 || regs[addr] != nil {
				return nil, fmt.Errorf("blocks[%d].address: overlapping or invalid register %d", i, addr)
			}
			regs[addr] = b
		}
	}
	var cases []struct{ ID, Fixture, Source string }
	if err := json.Unmarshal(files["tests/scenarios.json"], &cases); err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for i, c := range cases {
		if seen[c.ID] || c.Fixture != table.Fixture || !strings.HasPrefix(c.Source, "protocol.md#") || !strings.Contains(string(files["protocol.md"]), strings.TrimPrefix(c.Source, "protocol.md#")) {
			return nil, fmt.Errorf("tests/scenarios.json[%d]: duplicate id or unknown fixture/source", i)
		}
		seen[c.ID] = true
	}
	return regs, nil
}

func (r registers) read(start, n int) error {
	for i := start; i < start+n; i++ {
		if r[i] == nil || r[i].Access == "wo" {
			return fmt.Errorf("address %d is not readable", i)
		}
	}
	return nil
}

func (r registers) check(c config.ControlTemplate, s config.ControlStep, req modbus.Request) error {
	if s.Type != "modbus_write" {
		return r.read(int(req.Address), int(req.Quantity))
	}
	for i := 0; i < int(req.Quantity); i++ {
		addr := int(req.Address) + i
		b := r[addr]
		if b == nil || b.Access == "ro" {
			return fmt.Errorf("address %d is not writable", addr)
		}
		allowed := map[uint16]bool{}
		for _, v := range b.Allowed {
			allowed[v] = true
		}
		var v uint16
		switch req.Function {
		case 5:
			v = uint16(req.Data[0] & 1)
		case 15:
			v = uint16((req.Data[i/8] >> uint(i%8)) & 1)
		default:
			v = binary.BigEndian.Uint16(req.Data[i*2:])
		}
		if !allowed[v] {
			return fmt.Errorf("address %d: value %d outside allowed_values", addr, v)
		}
		if name, dynamic := strings.CutPrefix(strings.TrimSpace(s.ValueExpr), "params."); dynamic {
			for _, p := range c.Params {
				if p.Name != name || p.Type == "bool" {
					continue
				}
				// v1 enumerates physical register values. Reject dynamic conversions
				// that cannot be proved safe by checking a single integer interval.
				var lo, hi uint16
				if p.Type != "uint16" || req.Quantity != 1 || json.Unmarshal(p.Min, &lo) != nil || json.Unmarshal(p.Max, &hi) != nil {
					return fmt.Errorf("params.%s: cannot verify register range", name)
				}
				for x := int(lo); x <= int(hi); x++ {
					if !allowed[uint16(x)] {
						return fmt.Errorf("params.%s: value %d outside allowed_values at %d", name, x, addr)
					}
				}
			}
		}
	}
	return nil
}
