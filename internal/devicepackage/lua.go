package devicepackage

import (
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/script"
	"github.com/yuin/gopher-lua/ast"
	"github.com/yuin/gopher-lua/parse"
)

func api(e ast.Expr) string {
	a, ok := e.(*ast.AttrGetExpr)
	if !ok {
		return ""
	}
	obj, ok := a.Object.(*ast.IdentExpr)
	if !ok {
		return ""
	}
	key, ok := a.Key.(*ast.StringExpr)
	if !ok {
		return ""
	}
	return obj.Value + "." + key.Value
}

func checkLua(src string, t config.DeviceTemplate, r Runtime) error {
	if err := script.ValidateSource(src, "business.lua"); err != nil {
		return err
	}
	tree, err := parse.Parse(strings.NewReader(src), "business.lua")
	if err != nil {
		return err
	}
	return visit(reflect.ValueOf(tree), func(e ast.Expr) error {
		feature := api(e)
		switch feature {
		case "history.sync", "control.await", "state.load", "state.save", "schedule.daily", "schedule.every", "record.save", "record.exists", "record.query", "record.commit", "record.checkpoint":
			if !slices.Contains(r.Features, feature) {
				return fmt.Errorf("line %d: missing runtime feature %s", e.Line(), feature)
			}
		}
		call, ok := e.(*ast.FuncCallExpr)
		if !ok {
			return nil
		}
		name := api(call.Func)
		var ids []string
		switch name {
		case "control.execute", "control.await":
			for _, c := range t.ControlTemplates {
				ids = append(ids, c.ID)
			}
		case "point.get", "point.set":
			if name == "point.get" {
				for _, p := range t.Points {
					ids = append(ids, p.ID)
				}
			}
			for _, p := range t.VirtualPoints {
				ids = append(ids, p.ID)
			}
		case "task.enable", "task.trigger":
			for _, task := range t.Tasks {
				ids = append(ids, task.ID)
			}
		default:
			return nil
		}
		if len(call.Args) == 0 {
			return fmt.Errorf("line %d: missing %s reference", e.Line(), name)
		}
		if id, ok := call.Args[0].(*ast.StringExpr); ok && !slices.Contains(ids, id.Value) {
			return fmt.Errorf("line %d: unknown %s reference %q", e.Line(), name, id.Value)
		}
		return nil
	})
}

// gopher-lua has no visitor. Traverse exported AST fields only, before
// executing any code, so comments and string literals cannot add dependencies.
func visit(v reflect.Value, fn func(ast.Expr) error) error {
	switch v.Kind() {
	case reflect.Interface, reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		if v.Kind() == reflect.Pointer {
			if e, ok := v.Interface().(ast.Expr); ok {
				if err := fn(e); err != nil {
					return err
				}
			}
		}
		return visit(v.Elem(), fn)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Field(i).CanInterface() {
				if err := visit(v.Field(i), fn); err != nil {
					return err
				}
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if err := visit(v.Index(i), fn); err != nil {
				return err
			}
		}
	}
	return nil
}
