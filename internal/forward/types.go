// Package forward runs one independent, persistent delivery worker per
// enabled forwarding target and defines the protocol adapter seam.
package forward

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
)

// Message is one queued payload handed to an adapter. MsgID is stable across
// every retry of the same queue row.
type Message struct {
	MsgID     string
	Payload   []byte
	CreatedAt time.Time
}

// Adapter delivers one message to a target protocol. Send returns nil only
// after the protocol-level acknowledgement that permits deleting the queue
// row. A RetryableError (any plain error) leaves the row queued; wrapping the
// error with Permanent removes it.
type Adapter interface {
	Send(ctx context.Context, msg Message) error
	Close() error
}

// PermanentError marks a delivery failure that must not be retried.
type PermanentError struct{ Err error }

func (e *PermanentError) Error() string {
	if e == nil || e.Err == nil {
		return "forward: permanent delivery error"
	}
	return e.Err.Error()
}

func (e *PermanentError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Permanent wraps err so that the queue row is removed without retrying.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	if IsPermanent(err) {
		return err
	}
	return &PermanentError{Err: err}
}

// IsPermanent reports whether an adapter explicitly rejected a message.
func IsPermanent(err error) bool {
	var permanent *PermanentError
	return errors.As(err, &permanent)
}

// AdapterFactory builds the adapter for one configured target.
type AdapterFactory func(target config.ForwardTarget) (Adapter, error)

var (
	adapterRegistryMu sync.RWMutex
	adapterRegistry   = make(map[string]AdapterFactory)
)

// RegisterAdapter installs the factory used for a target type. Later
// registrations replace earlier ones, which keeps test setup simple.
func RegisterAdapter(kind string, factory AdapterFactory) {
	if kind == "" || factory == nil {
		return
	}
	adapterRegistryMu.Lock()
	adapterRegistry[kind] = factory
	adapterRegistryMu.Unlock()
}

// NewAdapter constructs the registered adapter for a target. Unknown kinds
// are rejected before any worker starts.
func NewAdapter(target config.ForwardTarget) (Adapter, error) {
	adapterRegistryMu.RLock()
	factory := adapterRegistry[target.Type]
	adapterRegistryMu.RUnlock()
	if factory == nil {
		return nil, fmt.Errorf("forward: no adapter registered for target type %q", target.Type)
	}
	adapter, err := factory(target)
	if err != nil {
		return nil, err
	}
	if adapter == nil {
		return nil, fmt.Errorf("forward: adapter factory for type %q returned nil", target.Type)
	}
	return adapter, nil
}

// ControlHandler processes one raw downlink control frame and returns the
// acknowledgement bytes the adapter must publish.
type ControlHandler func(ctx context.Context, raw []byte) (ackPayload []byte, err error)

// ControlReceiver is implemented by adapters that support downlink control.
type ControlReceiver interface {
	ReceiveControl(ctx context.Context, handler ControlHandler) error
}

// Transformer applies a configured Lua transform script to an outbound
// payload. It is injected by the app runtime.
type Transformer interface {
	Transform(ctx context.Context, scriptID string, payload []byte) ([]byte, error)
}

// ControlExecutor is implemented by the control engine.
type ControlExecutor interface {
	Execute(context.Context, control.ExecuteRequest) (control.Execution, error)
}
