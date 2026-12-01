package rule

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

type actionTrace []string

func (a *actionTrace) SetTaskEnabled(device, task string, enabled bool) error {
	if enabled {
		*a = append(*a, "enable "+device+"."+task)
	} else {
		*a = append(*a, "pause "+device+"."+task)
	}
	return nil
}

func (a *actionTrace) TriggerTask(_ context.Context, device, task string) error {
	*a = append(*a, "trigger "+device+"."+task)
	return nil
}

func (a *actionTrace) SetVirtualPoint(device, name string, value any) error {
	*a = append(*a, "set "+device+"."+name+"="+string(value.(json.Number)))
	return nil
}

func TestRuleActionsOnOrderedBatches(t *testing.T) {
	equalOne := config.Condition{Op: "eq", Point: "meter.a", Value: json.RawMessage("1")}
	rising := config.Condition{Op: "rising_edge", Point: "meter.a"}
	bundle := &config.Bundle{Rules: []config.Rule{
		{ID: "collect", Type: "conditional_task", When: equalOne, TargetDeviceID: "meter", TargetTaskID: "conditional"},
		{ID: "pulse", Type: "event_task", When: rising, TargetDeviceID: "meter", TargetTaskID: "once"},
		{ID: "mirror", Type: "set_virtual_point", When: rising, TargetPoint: "meter.mirror", Value: json.RawMessage("7")},
		{ID: "relay", Type: "trigger_control", When: equalOne, TargetDeviceID: "meter", ControlTemplateID: "relay_on",
			CooldownMS: 1, Params: map[string]json.RawMessage{"value": json.RawMessage("true")}},
	}}
	var actions actionTrace
	engine, err := NewEngine(bundle, &actions, func(_ context.Context, request ControlRequest) error {
		if request.RuleID != "relay" || request.DeviceID != "meter" || request.TemplateID != "relay_on" ||
			string(request.Params["value"]) != "true" {
			t.Errorf("unexpected control request: %+v", request)
		}
		actions = append(actions, "control")
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	state := make([]ruleState, len(bundle.Rules))
	view := evaluation{latest: map[pointRef]point.PointValue{}, lastGood: map[pointRef]any{}, updated: map[pointRef]struct{}{}}
	batch := func(id string, value int, quality point.Quality) {
		engine.evaluateBatch(t.Context(), view, state, event.PointBatchEvent{Values: []point.PointValue{
			{DeviceID: "meter", PointID: id, EngValue: value, Quality: quality},
		}})
	}
	batch("a", 0, point.QualityGood)
	batch("a", 1, point.QualityGood)
	batch("a", 1, point.QualityGood)
	batch("unrelated", 1, point.QualityGood)
	batch("a", 0, point.QualityGood)
	batch("a", 1, point.QualityStale)
	batch("a", 1, point.QualityGood)

	want := actionTrace{"enable meter.conditional", "trigger meter.once", "set meter.mirror=7", "control",
		"pause meter.conditional", "enable meter.conditional", "trigger meter.once", "set meter.mirror=7"}
	if !reflect.DeepEqual(actions, want) {
		t.Fatalf("actions = %q, want %q", actions, want)
	}
	if engine.rules[3].cooldown < time.Second || !state[3].nextControl.After(time.Now()) {
		t.Fatal("control rule did not apply the minimum cooldown")
	}
	state[3].nextControl = time.Now().Add(-time.Second)
	batch("a", 1, point.QualityGood)
	if len(actions) != len(want)+1 || actions[len(want)] != "control" {
		t.Fatalf("control should be eligible again after cooldown, got %q", actions)
	}
}

func TestConditionOperatorsAndQuality(t *testing.T) {
	number := pointRef{"meter", "num"}
	flag := pointRef{"meter", "flag"}
	text := pointRef{"meter", "text"}
	view := evaluation{
		latest: map[pointRef]point.PointValue{
			number: {Quality: point.QualityGood, EngValue: uint64(9007199254740993)},
			flag:   {Quality: point.QualityGood, EngValue: false},
			text:   {Quality: point.QualityPaused, EngValue: "held"},
		},
		lastGood: map[pointRef]any{number: uint64(9007199254740992), flag: true},
		updated:  map[pointRef]struct{}{number: {}, flag: {}},
	}
	for _, tc := range []struct {
		name, input string
		want        bool
	}{
		{"exact integer", `{"op":"eq","point":"num","value":9007199254740993}`, true},
		{"ne", `{"op":"ne","point":"num","value":9007199254740992}`, true},
		{"gt", `{"op":"gt","point":"num","value":9007199254740992}`, true},
		{"gte", `{"op":"gte","point":"num","value":9007199254740993}`, true},
		{"lt", `{"op":"lt","point":"num","value":9007199254740994}`, true},
		{"lte", `{"op":"lte","point":"num","value":9007199254740992}`, false},
		{"changed", `{"op":"changed","point":"num"}`, true},
		{"falling", `{"op":"falling_edge","point":"flag"}`, true},
		{"rising", `{"op":"rising_edge","point":"flag"}`, false},
		{"quality", `{"op":"quality_is","point":"text","value":"paused"}`, true},
		{"default quality", `{"op":"eq","point":"text","value":"held"}`, false},
		{"explicit quality override", `{"op":"eq","point":"text","value":"held","allow_non_good":true}`, true},
		{"nested logic", `{"op":"and","children":[{"op":"not","children":[{"op":"rising_edge","point":"flag"}]},{"op":"or","children":[{"op":"eq","point":"flag","value":true},{"op":"eq","point":"flag","value":false}]}]}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var source config.Condition
			if err := json.Unmarshal([]byte(tc.input), &source); err != nil {
				t.Fatal(err)
			}
			condition, err := compileCondition(source, "meter", map[pointRef]struct{}{})
			if err != nil {
				t.Fatal(err)
			}
			if matched := condition.match(view); matched != tc.want {
				t.Fatalf("match = %t, want %t", matched, tc.want)
			}
		})
	}
}
