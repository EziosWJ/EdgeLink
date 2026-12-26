package script

import (
	"fmt"
	"math"
	"math/bits"
	"strings"

	lua "github.com/yuin/gopher-lua"
	"github.com/yuin/gopher-lua/ast"
	"github.com/yuin/gopher-lua/parse"
)

const (
	maxSourceBytes = 64 << 10
	maxStringBytes = 16 << 10
	maxArrayIndex  = 8192

	concatHelper = "$concat"
	keyHelper    = "$tablekey"
	loopHelper   = "$loop"
)

func compile(source, name string) (*lua.FunctionProto, error) {
	if len(source) > maxSourceBytes {
		return nil, fmt.Errorf("Lua source exceeds %d bytes", maxSourceBytes)
	}
	stmts, err := parse.Parse(strings.NewReader(source), name)
	if err != nil {
		return nil, err
	}
	guardStatements(stmts)
	// The wrapper receives the guards as lexical bindings that script source
	// cannot name or replace, even when it changes globals or metatables.
	chunk := &ast.FunctionExpr{ParList: &ast.ParList{HasVargs: true}, Stmts: stmts}
	if len(stmts) > 0 {
		chunk.SetLine(stmts[0].Line())
		chunk.SetLastLine(stmts[len(stmts)-1].LastLine())
	}
	wrapper := &ast.FunctionExpr{
		ParList: &ast.ParList{Names: []string{concatHelper, keyHelper, loopHelper}},
		Stmts:   []ast.Stmt{&ast.ReturnStmt{Exprs: []ast.Expr{chunk}}},
	}
	return lua.Compile([]ast.Stmt{&ast.ReturnStmt{Exprs: []ast.Expr{wrapper}}}, name)
}

func newSandbox(proto *lua.FunctionProto) (*lua.LState, *lua.LFunction, error) {
	l := lua.NewState(lua.Options{
		SkipOpenLibs: true, CallStackSize: 64,
		RegistrySize: 512, RegistryMaxSize: 4096, RegistryGrowStep: 256,
	})
	for _, lib := range []struct {
		name string
		open lua.LGFunction
	}{
		{lua.BaseLibName, lua.OpenBase}, {lua.StringLibName, lua.OpenString},
		{lua.TabLibName, lua.OpenTable}, {lua.MathLibName, lua.OpenMath},
	} {
		l.Push(l.NewFunction(lib.open))
		l.Push(lua.LString(lib.name))
		l.Call(1, 0)
	}
	for _, name := range []string{
		"collectgarbage", "dofile", "load", "loadfile", "loadstring", "module", "require",
		"getfenv", "setfenv", "newproxy", "print", "_printregs",
	} {
		l.SetGlobal(name, lua.LNil)
	}
	str := l.GetGlobal("string").(*lua.LTable)
	for _, name := range []string{"dump", "find", "format", "gfind", "gmatch", "gsub", "match"} {
		str.RawSetString(name, lua.LNil)
	}
	l.SetField(str, "rep", l.NewFunction(repeatString))
	tab := l.GetGlobal("table").(*lua.LTable)
	l.SetField(tab, "concat", l.NewFunction(joinTable))
	l.SetField(tab, "insert", l.NewFunction(insertTable))
	l.SetGlobal("rawset", l.NewFunction(rawSet))
	l.SetField(l.GetGlobal("math"), "randomseed", lua.LNil)
	l.SetGlobal("bit32", l.SetFuncs(l.NewTable(), bit32Functions()))

	if err := l.CallByParam(lua.P{Fn: l.NewFunctionFromProto(proto), NRet: 1, Protect: true}); err != nil {
		l.Close()
		return nil, nil, err
	}
	wrapper := l.Get(-1)
	l.Pop(1)
	if err := l.CallByParam(lua.P{Fn: wrapper, NRet: 1, Protect: true},
		l.NewFunction(concatStrings), l.NewFunction(tableKey), l.NewFunction(countLoop)); err != nil {
		l.Close()
		return nil, nil, err
	}
	chunk := l.Get(-1).(*lua.LFunction)
	l.Pop(1)
	return l, chunk, nil
}

func guardStatements(stmts []ast.Stmt) {
	for _, stmt := range stmts {
		switch s := stmt.(type) {
		case *ast.AssignStmt:
			guardExpressions(s.Lhs)
			guardExpressions(s.Rhs)
			for _, target := range s.Lhs {
				if attr, ok := target.(*ast.AttrGetExpr); ok {
					attr.Key = guardKey(attr.Key)
				}
			}
		case *ast.LocalAssignStmt:
			guardExpressions(s.Exprs)
		case *ast.FuncCallStmt:
			s.Expr = guardExpression(s.Expr)
		case *ast.DoBlockStmt:
			guardStatements(s.Stmts)
		case *ast.WhileStmt:
			s.Condition = guardExpression(s.Condition)
			s.Stmts = guardLoop(s.Stmts, s.Line())
		case *ast.RepeatStmt:
			s.Condition = guardExpression(s.Condition)
			s.Stmts = guardLoop(s.Stmts, s.Line())
		case *ast.IfStmt:
			s.Condition = guardExpression(s.Condition)
			guardStatements(s.Then)
			guardStatements(s.Else)
		case *ast.NumberForStmt:
			s.Init, s.Limit, s.Step = guardExpression(s.Init), guardExpression(s.Limit), guardExpression(s.Step)
			s.Stmts = guardLoop(s.Stmts, s.Line())
		case *ast.GenericForStmt:
			guardExpressions(s.Exprs)
			s.Stmts = guardLoop(s.Stmts, s.Line())
		case *ast.FuncDefStmt:
			s.Name.Func, s.Name.Receiver = guardExpression(s.Name.Func), guardExpression(s.Name.Receiver)
			guardStatements(s.Func.Stmts)
		case *ast.ReturnStmt:
			guardExpressions(s.Exprs)
		}
	}
}

func guardExpressions(exprs []ast.Expr) {
	for i, expr := range exprs {
		exprs[i] = guardExpression(expr)
	}
}

func guardExpression(expr ast.Expr) ast.Expr {
	switch e := expr.(type) {
	case *ast.AttrGetExpr:
		e.Object, e.Key = guardExpression(e.Object), guardExpression(e.Key)
	case *ast.TableExpr:
		for _, f := range e.Fields {
			f.Key, f.Value = guardKey(guardExpression(f.Key)), guardExpression(f.Value)
		}
	case *ast.FuncCallExpr:
		e.Func, e.Receiver = guardExpression(e.Func), guardExpression(e.Receiver)
		guardExpressions(e.Args)
	case *ast.StringConcatOpExpr:
		return guardCall(e, concatHelper, guardExpression(e.Lhs), guardExpression(e.Rhs))
	case *ast.LogicalOpExpr:
		e.Lhs, e.Rhs = guardExpression(e.Lhs), guardExpression(e.Rhs)
	case *ast.RelationalOpExpr:
		e.Lhs, e.Rhs = guardExpression(e.Lhs), guardExpression(e.Rhs)
	case *ast.ArithmeticOpExpr:
		e.Lhs, e.Rhs = guardExpression(e.Lhs), guardExpression(e.Rhs)
	case *ast.UnaryMinusOpExpr:
		e.Expr = guardExpression(e.Expr)
	case *ast.UnaryNotOpExpr:
		e.Expr = guardExpression(e.Expr)
	case *ast.UnaryLenOpExpr:
		e.Expr = guardExpression(e.Expr)
	case *ast.FunctionExpr:
		guardStatements(e.Stmts)
	}
	return expr
}

func guardKey(key ast.Expr) ast.Expr {
	if key == nil {
		return nil
	}
	if _, literal := key.(*ast.StringExpr); literal {
		return key
	}
	return guardCall(key, keyHelper, key)
}

func guardCall(source ast.Expr, name string, args ...ast.Expr) ast.Expr {
	fn := &ast.IdentExpr{Value: name}
	fn.SetLine(source.Line())
	call := &ast.FuncCallExpr{Func: fn, Args: args, AdjustRet: true}
	call.SetLine(source.Line())
	call.SetLastLine(source.LastLine())
	return call
}

func concatStrings(l *lua.LState) int {
	left, right := l.CheckString(1), l.CheckString(2)
	if len(left)+len(right) > maxStringBytes {
		l.RaiseError("concatenation exceeds %d bytes", maxStringBytes)
	}
	l.Push(lua.LString(left + right))
	return 1
}

func repeatString(l *lua.LState) int {
	s, n := l.CheckString(1), math.Trunc(float64(l.CheckNumber(2)))
	if n <= 0 || s == "" {
		l.Push(lua.LString(""))
		return 1
	}
	if math.IsNaN(n) || n > float64(maxStringBytes/len(s)) {
		l.RaiseError("repetition exceeds %d bytes", maxStringBytes)
	}
	l.Push(lua.LString(strings.Repeat(s, int(n))))
	return 1
}

func joinTable(l *lua.LState) int {
	table := l.CheckTable(1)
	sep := l.OptString(2, "")
	first := max(1, l.OptInt(3, 1))
	length := table.Len()
	last := min(length, l.OptInt(4, length))
	var out strings.Builder
	for i := first; i <= last; i++ {
		checkContext(l)
		value := table.RawGetInt(i)
		if !lua.LVCanConvToString(value) {
			l.RaiseError("invalid value at index %d for table.concat", i)
		}
		s := lua.LVAsString(value)
		if i != first {
			writeString(l, &out, sep)
		}
		writeString(l, &out, s)
	}
	l.Push(lua.LString(out.String()))
	return 1
}

func writeString(l *lua.LState, out *strings.Builder, s string) {
	if len(s) > maxStringBytes-out.Len() {
		l.RaiseError("concatenation exceeds %d bytes", maxStringBytes)
	}
	out.WriteString(s)
}

func checkTableKey(l *lua.LState, key lua.LValue) {
	if n, ok := key.(lua.LNumber); ok && n > maxArrayIndex && n < lua.LNumber(lua.MaxArrayIndex) &&
		math.Trunc(float64(n)) == float64(n) {
		l.RaiseError("array index exceeds %d", maxArrayIndex)
	}
}

func tableKey(l *lua.LState) int {
	checkTableKey(l, l.Get(1))
	l.SetTop(1)
	return 1
}

func rawSet(l *lua.LState) int {
	table, key, value := l.CheckTable(1), l.CheckAny(2), l.CheckAny(3)
	checkTableKey(l, key)
	l.RawSet(table, key, value)
	l.Push(table)
	return 1
}

func insertTable(l *lua.LState) int {
	table := l.CheckTable(1)
	if table.Len() >= maxArrayIndex {
		l.RaiseError("table.insert length out of range")
	}
	if l.GetTop() == 2 {
		table.Append(l.Get(2))
		return 0
	}
	index := l.CheckInt(2)
	if index < 1 || index > maxArrayIndex {
		l.RaiseError("table.insert index out of range")
	}
	table.Insert(index, l.CheckAny(3))
	return 0
}

func checkContext(l *lua.LState) {
	if ctx := l.Context(); ctx != nil && ctx.Err() != nil {
		l.RaiseError("%s", ctx.Err())
	}
}

func bit32Functions() map[string]lua.LGFunction {
	return map[string]lua.LGFunction{
		"band": foldBits(^uint32(0), func(a, b uint32) uint32 { return a & b }),
		"bor":  foldBits(0, func(a, b uint32) uint32 { return a | b }),
		"bxor": foldBits(0, func(a, b uint32) uint32 { return a ^ b }),
		"bnot": func(l *lua.LState) int {
			l.Push(lua.LNumber(^bitArgument(l, 1)))
			return 1
		},
		"lshift":  shiftBits(true),
		"rshift":  shiftBits(false),
		"lrotate": rotateBits(1),
		"rrotate": rotateBits(-1),
	}
}

func bitArgument(l *lua.LState, index int) uint32 {
	n := float64(l.CheckNumber(index))
	if math.IsNaN(n) || math.IsInf(n, 0) {
		l.ArgError(index, "finite number required")
	}
	return uint32(int64(math.Mod(math.Trunc(n), 1<<32)))
}

func foldBits(initial uint32, combine func(uint32, uint32) uint32) lua.LGFunction {
	return func(l *lua.LState) int {
		result := initial
		for i := 1; i <= l.GetTop(); i++ {
			result = combine(result, bitArgument(l, i))
		}
		l.Push(lua.LNumber(result))
		return 1
	}
}

func shiftBits(left bool) lua.LGFunction {
	return func(l *lua.LState) int {
		n, count := bitArgument(l, 1), math.Trunc(float64(l.CheckNumber(2)))
		var result uint32
		if count > -32 && count < 32 {
			if (count >= 0) == left {
				result = n << uint(math.Abs(count))
			} else {
				result = n >> uint(math.Abs(count))
			}
		}
		l.Push(lua.LNumber(result))
		return 1
	}
}

func rotateBits(direction int) lua.LGFunction {
	return func(l *lua.LState) int {
		n, count := bitArgument(l, 1), bitArgument(l, 2)%32
		l.Push(lua.LNumber(bits.RotateLeft32(n, direction*int(count))))
		return 1
	}
}

// ValidateSource applies the same source limits and guards as Runner without
// constructing a VM or executing the chunk.
func ValidateSource(source, name string) error {
	_, err := compile(source, name)
	return err
}

// NewBehavior compiles a simulator chunk in a separate VM without business
// bindings. The caller sets the scenario deadline and owns the returned VM.
func NewBehavior(source string) (*lua.LState, *lua.LFunction, error) {
	proto, err := compile(source, "simulator/behavior.lua")
	if err != nil {
		return nil, nil, err
	}
	l, fn, err := newSandbox(proto)
	if err == nil {
		l.SetField(l.GetGlobal("math"), "random", lua.LNil)
	}
	return l, fn, err
}

type loopKey struct{}

func countLoop(l *lua.LState) int {
	if ctx := l.Context(); ctx != nil {
		if left, ok := ctx.Value(loopKey{}).(*int); ok {
			*left--
			if *left < 0 {
				l.RaiseError("loop budget exceeded")
			}
		}
	}
	return 0
}
func guardLoop(body []ast.Stmt, line int) []ast.Stmt {
	guardStatements(body)
	fn := &ast.IdentExpr{Value: loopHelper}
	fn.SetLine(line)
	call := &ast.FuncCallExpr{Func: fn}
	call.SetLine(line)
	check := &ast.FuncCallStmt{Expr: call}
	check.SetLine(line)
	return append([]ast.Stmt{check}, body...)
}
