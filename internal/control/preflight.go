package control

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
)

// Preflight checks both endpoints. Expressions are single parameter references
// or literals, so independent parameters never need a Cartesian product.
func Preflight(c config.ControlTemplate, check func(config.ControlStep, modbus.Request) error) error {
	low, high := map[string]any{}, map[string]any{}
	for i, p := range c.Params {
		if _, ok := low[p.Name]; ok || p.Name == "" {
			return fmt.Errorf("params[%d].name: duplicate or empty", i)
		}
		if p.Type == "bool" {
			low[p.Name], high[p.Name] = false, true
		} else {
			if strings.HasSuffix(p.Type, "[]") {
				return fmt.Errorf("params[%d]: unbounded array length", i)
			}
			for j, raw := range []json.RawMessage{p.Min, p.Max} {
				var v any
				if decodeJSON(raw, &v) != nil || v == nil {
					return fmt.Errorf("params[%d]: numeric min and max required", i)
				}
				[]map[string]any{low, high}[j][p.Name] = v
			}
		}
		if len(p.Default) > 0 {
			var v any
			if decodeJSON(p.Default, &v) != nil {
				return fmt.Errorf("params[%d].default: invalid JSON", i)
			}
			if err := validateParamValues(p, p.Type, []any{v}); err != nil {
				return fmt.Errorf("params[%d].default: %w", i, err)
			}
		}
	}
	for _, values := range []map[string]any{low, high} {
		params, _, err := bindParams(c.Params, values)
		if err != nil {
			return fmt.Errorf("params: %w", err)
		}
		for k, list := range [][]config.ControlStep{c.Steps, c.CleanupSteps} {
			for i, s := range list {
				compiled, err := compileStep("draft", 1, s, params)
				if err == nil && compiled.request.Function != 0 {
					req := compiled.request
					_, err = modbus.EncodePDU(req)
					if int(req.Address)+int(req.Quantity) > 65536 {
						err = fmt.Errorf("address + quantity exceeds 65536")
					}
					if err == nil {
						err = check(s, req)
					}
					if s.Quantity != 0 && s.Quantity != int(req.Quantity) {
						err = fmt.Errorf("quantity differs from encoded length %d", req.Quantity)
					}
				}
				if err != nil {
					return fmt.Errorf("%s[%d] (%s): %w", []string{"steps", "cleanup_steps"}[k], i, s.ID, err)
				}
			}
		}
	}
	return nil
}

// PreviewSteps uses the control compiler for offline frame assertions. It
// neither submits a job nor grants permission to execute it.
func PreviewSteps(c config.ControlTemplate, values map[string]any, unit byte) ([]modbus.Request, error) {
	params, _, err := bindParams(c.Params, values)
	if err != nil {
		return nil, err
	}
	plan, err := compileSteps("draft", unit, c.Steps, params)
	if err != nil {
		return nil, err
	}
	var requests []modbus.Request
	for _, s := range plan {
		if s.request.Function == 0 {
			return nil, fmt.Errorf("cannot preview %s", s.kind)
		}
		requests = append(requests, s.request)
	}
	return requests, nil
}
