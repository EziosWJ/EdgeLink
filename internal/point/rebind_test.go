package point_test

import (
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

func rebindBundle(points []config.Point, virtuals []config.VirtualPoint) *config.Bundle {
	return &config.Bundle{
		SchemaVersion: 1,
		System:        config.System{HistoryMaxMB: 16, ForwardQueueMaxMB: 8},
		Templates: []config.DeviceTemplate{{
			ID: "tpl_meter", Version: "1.0.0",
			Tasks: []config.Task{{
				ID: "read", Enabled: true, Mode: "periodic", IntervalMS: 1000,
				FunctionCode: 3, StartAddress: 0, Quantity: 2,
			}},
			Points: points, VirtualPoints: virtuals,
		}},
		Devices: []config.DeviceInstance{{
			ID: "dev_meter", Enabled: true, ChannelID: "ch", SlaveID: 1,
			TemplateID: "tpl_meter", TemplateVersion: "1.0.0",
		}},
	}
}

func TestStoreRebindPreservesExistingValuesAndRecomputesVirtuals(t *testing.T) {
	store, err := point.NewStore(rebindBundle(
		[]config.Point{
			{ID: "pt_a", TaskID: "read", Address: 0, DataType: "uint16"},
			{ID: "pt_b", TaskID: "read", Address: 1, DataType: "uint16"},
		},
		[]config.VirtualPoint{{
			ID: "pt_sum", DataType: "uint16", Source: "expression",
			Expression: "pt_a + pt_b", DependsOn: []string{"pt_a", "pt_b"},
		}},
	))
	if err != nil {
		t.Fatal(err)
	}
	at := time.Unix(100, 0)
	store.ApplyTask("dev_meter", "read", holdingResult([]byte{0, 5, 0, 7}), at)
	if value, ok := store.Get("dev_meter", "pt_sum"); !ok || value.EngValue != uint16(12) {
		t.Fatalf("initial virtual = %+v", value)
	}

	if err := store.Rebind(rebindBundle(
		[]config.Point{
			{ID: "pt_a", TaskID: "read", Address: 0, DataType: "uint16"},
			{ID: "pt_c", TaskID: "read", Address: 1, DataType: "uint16"},
		},
		[]config.VirtualPoint{{
			ID: "pt_sum", DataType: "uint16", Source: "expression",
			Expression: "pt_a * 2", DependsOn: []string{"pt_a"},
		}},
	)); err != nil {
		t.Fatal(err)
	}

	if value, ok := store.Get("dev_meter", "pt_a"); !ok || value.EngValue != uint16(5) || value.Quality != point.QualityGood {
		t.Fatalf("preserved point = %+v, found=%v", value, ok)
	}
	if _, ok := store.Get("dev_meter", "pt_b"); ok {
		t.Fatal("removed point is still registered")
	}
	if value, ok := store.Get("dev_meter", "pt_c"); !ok || value.Quality != point.QualityInit {
		t.Fatalf("new point = %+v, found=%v", value, ok)
	}
	if value, ok := store.Get("dev_meter", "pt_sum"); !ok || value.EngValue != uint16(10) || value.Quality != point.QualityGood {
		t.Fatalf("recomputed virtual = %+v, found=%v", value, ok)
	}
}
