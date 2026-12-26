package devicesim

import (
	"github.com/EziosWJ/EdgeLink/internal/devicepackage"
	"reflect"
	"strings"
	"testing"
)

func TestIsolated(t *testing.T) {
	p, e := devicepackage.Load("../../examples/devices/feeder-iiia", devicepackage.Runtime{Version: "1.0.0"})
	if e != nil {
		t.Fatal(e)
	}
	cases, e := Cases(p)
	if e != nil {
		t.Fatal(e)
	}
	for _, mode := range []string{"rtu", "tcp"} {
		for _, c := range cases {
			t.Run(mode+"/"+c.ID, func(t *testing.T) {
				o := Options{Transport: mode}
				r := Run(t.Context(), p, c, o)
				if r.Status != "pass" {
					t.Fatal(r.Message)
				}
				if again := Run(t.Context(), p, c, o); !reflect.DeepEqual(r, again) {
					t.Fatal("reset mismatch", again.Message)
				}
				o.Replay = r.Frames
				if replay := Run(t.Context(), p, c, o); !reflect.DeepEqual(replay, r) {
					t.Fatal("replay mismatch", replay.Message)
				}
				o.Replay[0].TX = "0000"
				if got := Run(t.Context(), p, c, o); got.Status == "pass" {
					t.Fatal("wrong request accepted")
				}
			})
		}
	}
	for _, fault := range []string{"timeout", "late", "disconnect", "exception", "corrupt"} {
		r := Run(t.Context(), p, cases[0], Options{Transport: "rtu", At: 2, Fault: fault})
		if r.Status == "pass" || !strings.HasPrefix(r.Message, "frame 2:") {
			t.Errorf("%s %s", fault, r.Message)
		}
	}
	if r := Run(t.Context(), p, cases[0], Options{Transport: "192.0.2.1"}); !strings.Contains(r.Message, "refusing target") {
		t.Fatal(r.Message)
	}
}
