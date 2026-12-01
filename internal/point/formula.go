package point

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"math/big"
	"strconv"
)

type expression struct {
	root ast.Expr
}

type resolveValue func(string) (any, error)

func parseExpression(source string) (expression, error) {
	root, err := parser.ParseExpr(source)
	if err != nil {
		return expression{}, fmt.Errorf("parse expression: %w", err)
	}
	return expression{root: root}, nil
}

func (e expression) eval(resolve resolveValue) (any, error) {
	return evalNode(e.root, resolve)
}

func evalNode(node ast.Expr, resolve resolveValue) (any, error) {
	switch n := node.(type) {
	case *ast.ParenExpr:
		return evalNode(n.X, resolve)
	case *ast.BasicLit:
		return literal(n)
	case *ast.Ident:
		switch n.Name {
		case "true":
			return true, nil
		case "false":
			return false, nil
		default:
			return resolve(n.Name)
		}
	case *ast.SelectorExpr:
		if device, ok := n.X.(*ast.Ident); ok {
			return resolve(device.Name + "." + n.Sel.Name)
		}
	case *ast.UnaryExpr:
		return evalUnary(n, resolve)
	case *ast.BinaryExpr:
		return evalBinary(n, resolve)
	case *ast.CallExpr:
		return evalCall(n, resolve)
	}
	return nil, fmt.Errorf("unsupported expression element %T", node)
}

func literal(n *ast.BasicLit) (any, error) {
	switch n.Kind {
	case token.INT:
		if v, err := strconv.ParseInt(n.Value, 0, 64); err == nil {
			return v, nil
		}
		return strconv.ParseUint(n.Value, 0, 64)
	case token.FLOAT:
		return strconv.ParseFloat(n.Value, 64)
	case token.STRING:
		return strconv.Unquote(n.Value)
	}
	return nil, fmt.Errorf("unsupported literal %q", n.Value)
}

func evalUnary(n *ast.UnaryExpr, resolve resolveValue) (any, error) {
	value, err := evalNode(n.X, resolve)
	if err != nil {
		return nil, err
	}
	switch n.Op {
	case token.ADD:
		if _, ok := number(value); ok {
			return value, nil
		}
	case token.SUB:
		switch v := value.(type) {
		case int64:
			if v != math.MinInt64 {
				return -v, nil
			}
		case uint64:
			if v == uint64(1)<<63 {
				return int64(math.MinInt64), nil
			}
		}
		if v, ok := number(value); ok {
			return -v, nil
		}
	case token.NOT:
		if v, ok := value.(bool); ok {
			return !v, nil
		}
	}
	return nil, fmt.Errorf("unsupported unary %s on %T", n.Op, value)
}

func evalBinary(n *ast.BinaryExpr, resolve resolveValue) (any, error) {
	left, err := evalNode(n.X, resolve)
	if err != nil {
		return nil, err
	}
	if n.Op == token.LAND || n.Op == token.LOR {
		a, ok := left.(bool)
		if !ok {
			return nil, fmt.Errorf("operator %s requires booleans", n.Op)
		}
		if (n.Op == token.LAND && !a) || (n.Op == token.LOR && a) {
			return a, nil
		}
		right, err := evalNode(n.Y, resolve)
		if err != nil {
			return nil, err
		}
		if b, ok := right.(bool); ok {
			return b, nil
		}
		return nil, fmt.Errorf("operator %s requires booleans", n.Op)
	}
	right, err := evalNode(n.Y, resolve)
	if err != nil {
		return nil, err
	}
	switch n.Op {
	case token.EQL, token.NEQ, token.LSS, token.LEQ, token.GTR, token.GEQ:
		return compare(n.Op, left, right)
	}
	a, okA := number(left)
	b, okB := number(right)
	if !okA || !okB {
		return nil, fmt.Errorf("operator %s requires numbers", n.Op)
	}
	switch n.Op {
	case token.ADD:
		return finite(a + b)
	case token.SUB:
		return finite(a - b)
	case token.MUL:
		return finite(a * b)
	case token.QUO:
		if b == 0 {
			return nil, fmt.Errorf("division by zero")
		}
		return finite(a / b)
	}
	return nil, fmt.Errorf("unsupported operator %s", n.Op)
}

func compare(op token.Token, left, right any) (bool, error) {
	if a, b := exactNumber(left), exactNumber(right); a != nil && b != nil {
		order := a.Cmp(b)
		switch op {
		case token.EQL:
			return order == 0, nil
		case token.NEQ:
			return order != 0, nil
		case token.LSS:
			return order < 0, nil
		case token.LEQ:
			return order <= 0, nil
		case token.GTR:
			return order > 0, nil
		case token.GEQ:
			return order >= 0, nil
		}
	}
	if op == token.EQL || op == token.NEQ {
		switch a := left.(type) {
		case bool:
			if b, ok := right.(bool); ok {
				return (a == b) == (op == token.EQL), nil
			}
		case string:
			if b, ok := right.(string); ok {
				return (a == b) == (op == token.EQL), nil
			}
		}
	}
	return false, fmt.Errorf("cannot compare %T and %T with %s", left, right, op)
}

func evalCall(call *ast.CallExpr, resolve resolveValue) (any, error) {
	fn, ok := call.Fun.(*ast.Ident)
	if !ok || call.Ellipsis.IsValid() {
		return nil, fmt.Errorf("unsupported function call")
	}
	if fn.Name == "point" {
		// Quoting keeps hyphenated IDs distinct from subtraction.
		if len(call.Args) == 1 {
			if arg, ok := call.Args[0].(*ast.BasicLit); ok && arg.Kind == token.STRING {
				ref, err := strconv.Unquote(arg.Value)
				if err != nil {
					return nil, err
				}
				return resolve(ref)
			}
		}
		return nil, fmt.Errorf("point requires one quoted point reference")
	}

	var minArgs, maxArgs int
	switch fn.Name {
	case "abs", "round":
		minArgs, maxArgs = 1, 1
	case "min", "max":
		minArgs, maxArgs = 2, len(call.Args)
	case "clamp":
		minArgs, maxArgs = 3, 3
	default:
		return nil, fmt.Errorf("unknown function %q", fn.Name)
	}
	if len(call.Args) < minArgs || len(call.Args) > maxArgs {
		return nil, fmt.Errorf("wrong number of arguments to %s", fn.Name)
	}
	args := make([]any, len(call.Args))
	for i, arg := range call.Args {
		v, err := evalNode(arg, resolve)
		if err != nil {
			return nil, err
		}
		if _, ok := number(v); !ok {
			return nil, fmt.Errorf("argument %d to %s must be a finite number", i+1, fn.Name)
		}
		args[i] = v
	}
	switch fn.Name {
	case "abs":
		v, _ := number(args[0])
		return math.Abs(v), nil
	case "round":
		v, _ := number(args[0])
		return math.Round(v), nil
	case "clamp":
		if higher, _ := compare(token.GTR, args[1], args[2]); higher {
			return nil, fmt.Errorf("clamp minimum exceeds maximum")
		}
		if lower, _ := compare(token.LSS, args[0], args[1]); lower {
			return args[1], nil
		}
		if higher, _ := compare(token.GTR, args[0], args[2]); higher {
			return args[2], nil
		}
		return args[0], nil
	}
	op := token.LSS
	if fn.Name == "max" {
		op = token.GTR
	}
	best := args[0]
	for _, arg := range args[1:] {
		if better, _ := compare(op, arg, best); better {
			best = arg
		}
	}
	return best, nil
}

func finite(v float64) (float64, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return v, fmt.Errorf("non-finite number")
	}
	return v, nil
}

func number(value any) (float64, bool) {
	switch v := value.(type) {
	case int16:
		return float64(v), true
	case uint16:
		return float64(v), true
	case int32:
		return float64(v), true
	case uint32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint64:
		return float64(v), true
	case float32:
		f, err := finite(float64(v))
		return f, err == nil
	case float64:
		f, err := finite(v)
		return f, err == nil
	}
	return 0, false
}

func exactNumber(value any) *big.Rat {
	switch v := value.(type) {
	case int64:
		return new(big.Rat).SetInt64(v)
	case uint64:
		return new(big.Rat).SetUint64(v)
	default:
		if f, ok := number(value); ok {
			return new(big.Rat).SetFloat64(f)
		}
	}
	return nil
}
