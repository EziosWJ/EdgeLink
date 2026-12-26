package devicesim

import (
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/EziosWJ/EdgeLink/internal/devicepackage"
)

func TestSamples(t *testing.T) {
	for _, name := range []string{"basic-meter", "protection-relay", "feeder-iiia", "event-history", "fault-history", "daily-inspection"} {
		t.Run(name, func(t *testing.T) {
			p, err := devicepackage.Load("../../examples/devices/"+name, devicepackage.CurrentRuntime())
			if err != nil {
				t.Fatal(err)
			}
			cases, err := Cases(p)
			if err != nil {
				t.Fatal(err)
			}
			for _, mode := range []string{"tcp", "rtu"} {
				if mode == "rtu" && runtime.GOOS != "linux" {
					continue
				}
				for _, c := range cases {
					t.Run(mode+"/"+c.ID, func(t *testing.T) {
						opts := Options{Transport: mode}
						first := Run(t.Context(), p, c, opts)
						if first.Status != "pass" {
							t.Fatal(first.Message)
						}
						if again := Run(t.Context(), p, c, opts); !reflect.DeepEqual(first, again) {
							t.Fatal("nondeterministic reset", again.Message)
						}
						opts.Replay = first.Frames
						if got := Run(t.Context(), p, c, opts); !reflect.DeepEqual(first, got) {
							t.Fatal("offline replay mismatch", got.Message)
						}
					})
				}
			}
			if name == "event-history" {
				for _, fault := range []string{"duplicate", "overwrite"} {
					r := Run(t.Context(), p, cases[0], Options{Transport: "tcp", Fault: fault, At: 1})
					if r.Status != "fail" || !strings.HasPrefix(r.Message, "frame 1: response") {
						t.Fatal(fault, r.Message)
					}
				}
			}
		})
	}
}
