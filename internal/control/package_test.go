package control

import (
	"errors"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
	"testing"
)

func TestPackageWriteRequiresAuthorization(t *testing.T) {
	s := &controlScheduler{jobs: make(chan scheduler.SubmitRequest, 1)}
	e := testControl(t, point.QualityGood, s, NewMemoryAuditStore())
	target := e.devices["meter"]
	target.packageVersion = "1.0.0"
	e.devices["meter"] = target
	x, err := e.Execute(t.Context(), controlRequest("meter", ""))
	if !errors.Is(err, ErrPrecondition) || x.ErrorCode != "WriteNotAuthorized" {
		t.Fatal(x, err)
	}
	if _, err = e.ManualWrite(t.Context(), "tcp", "", modbus.Request{SlaveID: 1, Function: 6, Address: 10, Data: []byte{0, 1}}); !errors.Is(err, ErrPrecondition) {
		t.Fatal(err)
	}
	if len(s.jobs) != 0 {
		t.Fatal("unexpected transport submission")
	}
}
