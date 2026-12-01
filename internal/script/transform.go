package script

import (
	"context"
	"fmt"
	"time"

	lua "github.com/yuin/gopher-lua"

	"github.com/EziosWJ/EdgeLink/internal/config"
)

const defaultTransformTimeout = 2 * time.Second

type transformScript struct {
	proto   *lua.FunctionProto
	timeout time.Duration
}

// TransformEngine runs global scripts used by forward targets to reshape
// payloads. Each call uses a fresh sandbox. Scripts receive the payload as
// their first vararg (`local payload = ...`) and must return a string.
type TransformEngine struct {
	scripts map[string]transformScript
}

// NewTransformEngine compiles every enabled global script whose trigger is
// absent. Other scripts belong to the trigger runtime and are not addressable
// as transforms.
func NewTransformEngine(bundle *config.Bundle) (*TransformEngine, error) {
	if bundle == nil {
		return nil, fmt.Errorf("transform engine requires a config bundle")
	}
	t := &TransformEngine{scripts: make(map[string]transformScript)}
	for _, source := range bundle.Scripts {
		if !source.Enabled || source.Trigger != nil {
			continue
		}
		proto, err := compile(source.Source, source.ID)
		if err != nil {
			return nil, fmt.Errorf("transform script %q: %w", source.ID, err)
		}
		timeout := time.Duration(source.TimeoutMS) * time.Millisecond
		if timeout <= 0 || timeout > maxTimeoutMS {
			timeout = defaultTransformTimeout
		}
		t.scripts[source.ID] = transformScript{proto: proto, timeout: timeout}
	}
	return t, nil
}

// Transform runs one transform script against payload and returns its string
// result.
func (t *TransformEngine) Transform(ctx context.Context, scriptID string, payload []byte) ([]byte, error) {
	script, ok := t.scripts[scriptID]
	if !ok {
		return nil, fmt.Errorf("script: unknown transform script %q", scriptID)
	}
	l, chunk, err := newSandbox(script.proto)
	if err != nil {
		return nil, fmt.Errorf("script %q: %w", scriptID, err)
	}
	defer l.Close()
	callCtx, cancel := context.WithTimeout(ctx, script.timeout)
	defer cancel()
	l.SetContext(callCtx)
	if err := l.CallByParam(lua.P{Fn: chunk, NRet: 1, Protect: true}, lua.LString(string(payload))); err != nil {
		return nil, fmt.Errorf("script %q: %w", scriptID, err)
	}
	result := l.Get(-1)
	text, ok := result.(lua.LString)
	if !ok {
		return nil, fmt.Errorf("script %q returned %s, want string", scriptID, result.Type())
	}
	return []byte(text), nil
}
