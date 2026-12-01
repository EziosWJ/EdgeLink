package config

import (
	"reflect"
	"slices"
	"testing"
)

// diffTestBundle returns a bundle with two channels and one device on each,
// deliberately listed out of ID order so sorting is exercised.
func diffTestBundle() *Bundle {
	return &Bundle{
		SchemaVersion: 1,
		Channels: []Channel{
			{ID: "ch_b", Name: "Channel B", Enabled: true, Mode: "tcp",
				Network: &Network{Host: "127.0.0.1", Port: 502}},
			{ID: "ch_a", Name: "Channel A", Enabled: true, Mode: "tcp",
				Network: &Network{Host: "127.0.0.1", Port: 503}},
		},
		Templates: []DeviceTemplate{
			{ID: "tpl_meter", Version: "1.0.0", Name: "Meter",
				Tasks: []Task{{
					ID: "poll", Name: "Poll", Mode: "periodic", IntervalMS: 1000,
					FunctionCode: 3, StartAddress: 0, Quantity: 2, Enabled: true,
				}}},
			{ID: "tpl_unused", Version: "1.0.0", Name: "Unused"},
		},
		Devices: []DeviceInstance{
			{ID: "dev_b", Name: "Device B", Enabled: true, ChannelID: "ch_b", SlaveID: 1,
				TemplateID: "tpl_meter", TemplateVersion: "1.0.0"},
			{ID: "dev_a", Name: "Device A", Enabled: true, ChannelID: "ch_a", SlaveID: 1,
				TemplateID: "tpl_meter", TemplateVersion: "1.0.0"},
		},
		ForwardTargets: []ForwardTarget{
			{ID: "fwd_a", Name: "Forward A", Enabled: true, Type: "mqtt",
				MQTT: &MQTT{Broker: "tcp://broker:1883", Topic: "edgelink/a", QoS: 1}},
		},
		Rules:   []Rule{{ID: "rule_a", Name: "Rule A", Type: "set_point"}},
		Scripts: []Script{{ID: "script_a", Name: "Script A", Enabled: true, Source: "return true"}},
		ModbusSlave: ModbusSlave{
			Enabled: true, ListenAddr: "0.0.0.0:5020", UnitID: 1,
		},
	}
}

func assertStrings(t *testing.T, label string, got, want []string) {
	t.Helper()
	if len(got) == 0 && len(want) == 0 {
		return
	}
	if !slices.Equal(got, want) {
		t.Fatalf("%s = %v, want %v", label, got, want)
	}
}

func assertChangeSet(t *testing.T, label string, got ChangeSet, added, updated, removed []string) {
	t.Helper()
	assertStrings(t, label+".added", got.Added, added)
	assertStrings(t, label+".updated", got.Updated, updated)
	assertStrings(t, label+".removed", got.Removed, removed)
}

func assertNoChanges(t *testing.T, plan Plan) {
	t.Helper()
	assertChangeSet(t, "channels", plan.Channels, nil, nil, nil)
	assertChangeSet(t, "forward_targets", plan.ForwardTargets, nil, nil, nil)
	assertChangeSet(t, "devices", plan.Devices, nil, nil, nil)
	assertStrings(t, "affected_channels", plan.AffectedChannels, nil)
	if plan.RulesChanged || plan.ScriptsChanged || plan.ModbusSlaveChanged {
		t.Fatalf("unexpected global changes: rules=%v scripts=%v slave=%v",
			plan.RulesChanged, plan.ScriptsChanged, plan.ModbusSlaveChanged)
	}
}

func TestDiffDeviceTemplateAutomation(t *testing.T) {
	old := diffTestBundle()
	next := diffTestBundle()
	next.Templates[0].Rules = []Rule{{ID: "rule_meter"}}
	next.Templates[0].Scripts = []Script{{ID: "script_meter", Source: "return"}}
	plan := Diff(old, next)
	if !plan.RulesChanged || !plan.ScriptsChanged {
		t.Fatalf("template automation was omitted from diff: %+v", plan)
	}

	old = next
	next = diffTestBundle()
	next.Templates[0] = old.Templates[0]
	next.Devices[1].Enabled = false
	plan = Diff(old, next)
	if !plan.RulesChanged || !plan.ScriptsChanged {
		t.Fatalf("disabled device automation was omitted from diff: %+v", plan)
	}
}

func TestDiffDeviceChangeOnlyAffectsItsChannel(t *testing.T) {
	t.Run("instance field", func(t *testing.T) {
		newBundle := diffTestBundle()
		newBundle.Devices[0].Name = "Device B renamed"

		plan := Diff(diffTestBundle(), newBundle)
		assertChangeSet(t, "channels", plan.Channels, nil, nil, nil)
		assertChangeSet(t, "devices", plan.Devices, nil, []string{"dev_b"}, nil)
		assertChangeSet(t, "forward_targets", plan.ForwardTargets, nil, nil, nil)
		assertStrings(t, "affected_channels", plan.AffectedChannels, []string{"ch_b"})
		if plan.RulesChanged || plan.ScriptsChanged || plan.ModbusSlaveChanged {
			t.Fatalf("device change reported global changes: %+v", plan)
		}
		if slices.Contains(plan.AffectedChannels, "ch_a") {
			t.Fatalf("channel A was marked affected by a change on channel B: %v", plan.AffectedChannels)
		}
	})

	t.Run("device overrides", func(t *testing.T) {
		newBundle := diffTestBundle()
		newBundle.Devices[0].Overrides = &Overrides{TaskIntervalsMS: map[string]int{"poll": 500}}

		plan := Diff(diffTestBundle(), newBundle)
		assertChangeSet(t, "devices", plan.Devices, nil, []string{"dev_b"}, nil)
		assertStrings(t, "affected_channels", plan.AffectedChannels, []string{"ch_b"})
	})
}

func TestDiffChannelDefinitionChangeMarksChannel(t *testing.T) {
	newBundle := diffTestBundle()
	newBundle.Channels[0].Enabled = false // ch_b

	plan := Diff(diffTestBundle(), newBundle)
	assertChangeSet(t, "channels", plan.Channels, nil, []string{"ch_b"}, nil)
	assertChangeSet(t, "devices", plan.Devices, nil, nil, nil)
	assertStrings(t, "affected_channels", plan.AffectedChannels, []string{"ch_b"})

	// A newly added channel is reported in Channels.Added; an empty channel
	// needs no worker restart, so it is not listed as affected.
	withNew := diffTestBundle()
	withNew.Channels = append(withNew.Channels, Channel{ID: "ch_c", Name: "Channel C", Enabled: true, Mode: "tcp",
		Network: &Network{Host: "127.0.0.1", Port: 504}})
	plan = Diff(diffTestBundle(), withNew)
	assertChangeSet(t, "channels", plan.Channels, []string{"ch_c"}, nil, nil)
	assertStrings(t, "affected_channels", plan.AffectedChannels, nil)
}

func TestDiffTemplateChangePropagatesToDeviceChannels(t *testing.T) {
	newBundle := diffTestBundle()
	newBundle.Templates[0].Tasks[0].IntervalMS = 250 // tpl_meter 1.0.0, used by both devices

	plan := Diff(diffTestBundle(), newBundle)
	assertChangeSet(t, "channels", plan.Channels, nil, nil, nil)
	assertChangeSet(t, "devices", plan.Devices, nil, []string{"dev_a", "dev_b"}, nil)
	assertStrings(t, "affected_channels", plan.AffectedChannels, []string{"ch_a", "ch_b"})
	if plan.RulesChanged || plan.ScriptsChanged || plan.ModbusSlaveChanged {
		t.Fatalf("template change reported global changes: %+v", plan)
	}
}

func TestDiffUnusedTemplateChangesDoNotAffectChannels(t *testing.T) {
	t.Run("existing unreferenced template", func(t *testing.T) {
		newBundle := diffTestBundle()
		newBundle.Templates[1].Name = "Unused renamed" // tpl_unused is used by no device

		plan := Diff(diffTestBundle(), newBundle)
		assertNoChanges(t, plan)
	})

	t.Run("new unreferenced template version", func(t *testing.T) {
		newBundle := diffTestBundle()
		newBundle.Templates = append(newBundle.Templates, DeviceTemplate{
			ID: "tpl_meter", Version: "1.1.0", Name: "Meter v1.1",
			Tasks: []Task{{
				ID: "poll", Name: "Poll", Mode: "periodic", IntervalMS: 500,
				FunctionCode: 3, StartAddress: 0, Quantity: 2, Enabled: true,
			}},
		})

		plan := Diff(diffTestBundle(), newBundle)
		assertNoChanges(t, plan)
	})
}

func TestDiffDeviceChannelMoveMarksBothChannels(t *testing.T) {
	newBundle := diffTestBundle()
	newBundle.Devices[0].ChannelID = "ch_a" // dev_b moves from ch_b to ch_a

	plan := Diff(diffTestBundle(), newBundle)
	assertChangeSet(t, "channels", plan.Channels, nil, nil, nil)
	assertChangeSet(t, "devices", plan.Devices, nil, []string{"dev_b"}, nil)
	assertStrings(t, "affected_channels", plan.AffectedChannels, []string{"ch_a", "ch_b"})
}

func TestDiffDeviceAddAndRemove(t *testing.T) {
	t.Run("added device", func(t *testing.T) {
		newBundle := diffTestBundle()
		newBundle.Devices = append(newBundle.Devices, DeviceInstance{
			ID: "dev_c", Name: "Device C", Enabled: true, ChannelID: "ch_b", SlaveID: 2,
			TemplateID: "tpl_meter", TemplateVersion: "1.0.0",
		})

		plan := Diff(diffTestBundle(), newBundle)
		assertChangeSet(t, "devices", plan.Devices, []string{"dev_c"}, nil, nil)
		assertStrings(t, "affected_channels", plan.AffectedChannels, []string{"ch_b"})
	})

	t.Run("removed device", func(t *testing.T) {
		newBundle := diffTestBundle()
		newBundle.Devices = []DeviceInstance{newBundle.Devices[1]} // keep only dev_a

		plan := Diff(diffTestBundle(), newBundle)
		assertChangeSet(t, "devices", plan.Devices, nil, nil, []string{"dev_b"})
		assertStrings(t, "affected_channels", plan.AffectedChannels, []string{"ch_b"})
	})
}

func TestDiffForwardTargets(t *testing.T) {
	t.Run("updated nested config", func(t *testing.T) {
		newBundle := diffTestBundle()
		newBundle.ForwardTargets[0].MQTT.QoS = 2

		plan := Diff(diffTestBundle(), newBundle)
		assertChangeSet(t, "forward_targets", plan.ForwardTargets, nil, []string{"fwd_a"}, nil)
		assertChangeSet(t, "channels", plan.Channels, nil, nil, nil)
		assertChangeSet(t, "devices", plan.Devices, nil, nil, nil)
		assertStrings(t, "affected_channels", plan.AffectedChannels, nil)
	})

	t.Run("added", func(t *testing.T) {
		newBundle := diffTestBundle()
		newBundle.ForwardTargets = append(newBundle.ForwardTargets, ForwardTarget{
			ID: "fwd_b", Name: "Forward B", Enabled: true, Type: "http",
			HTTP: &HTTP{URL: "http://example.test/ingest"},
		})

		plan := Diff(diffTestBundle(), newBundle)
		assertChangeSet(t, "forward_targets", plan.ForwardTargets, []string{"fwd_b"}, nil, nil)
	})

	t.Run("removed", func(t *testing.T) {
		newBundle := diffTestBundle()
		newBundle.ForwardTargets = nil

		plan := Diff(diffTestBundle(), newBundle)
		assertChangeSet(t, "forward_targets", plan.ForwardTargets, nil, nil, []string{"fwd_a"})
	})

	t.Run("sorted updates", func(t *testing.T) {
		oldBundle := diffTestBundle()
		oldBundle.ForwardTargets = append(oldBundle.ForwardTargets, ForwardTarget{
			ID: "fwd_b", Name: "Forward B", Enabled: true, Type: "http",
			HTTP: &HTTP{URL: "http://example.test/ingest"},
		})
		newBundle := diffTestBundle()
		newBundle.ForwardTargets = append(newBundle.ForwardTargets, ForwardTarget{
			ID: "fwd_b", Name: "Forward B changed", Enabled: true, Type: "http",
			HTTP: &HTTP{URL: "http://example.test/ingest"},
		})
		newBundle.ForwardTargets[0].Name = "Forward A changed"

		plan := Diff(oldBundle, newBundle)
		assertChangeSet(t, "forward_targets", plan.ForwardTargets, nil, []string{"fwd_a", "fwd_b"}, nil)
	})
}

func TestDiffRulesScriptsAndSlaveFlags(t *testing.T) {
	base := diffTestBundle()
	tests := []struct {
		name    string
		mutate  func(*Bundle)
		rules   bool
		scripts bool
		slave   bool
	}{
		{
			name:   "rules",
			mutate: func(b *Bundle) { b.Rules[0].Name = "Rule A changed" },
			rules:  true,
		},
		{
			name:    "scripts",
			mutate:  func(b *Bundle) { b.Scripts[0].Source = "return false" },
			scripts: true,
		},
		{
			name: "modbus slave",
			mutate: func(b *Bundle) {
				b.ModbusSlave.Mappings = []SlaveMapping{{
					ID: "map_a", RegisterType: "holding", Address: 0, DataType: "uint16",
					Access: "ro", SourcePoint: "dev_a.poll.voltage",
				}}
			},
			slave: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			next := diffTestBundle()
			tc.mutate(next)
			plan := Diff(base, next)
			if plan.RulesChanged != tc.rules || plan.ScriptsChanged != tc.scripts ||
				plan.ModbusSlaveChanged != tc.slave {
				t.Fatalf("flags = (rules %v, scripts %v, slave %v), want (%v, %v, %v)",
					plan.RulesChanged, plan.ScriptsChanged, plan.ModbusSlaveChanged,
					tc.rules, tc.scripts, tc.slave)
			}
			assertChangeSet(t, "channels", plan.Channels, nil, nil, nil)
			assertChangeSet(t, "devices", plan.Devices, nil, nil, nil)
			assertStrings(t, "affected_channels", plan.AffectedChannels, nil)
		})
	}
}

func TestDiffChangeSetsAreSorted(t *testing.T) {
	oldBundle := &Bundle{
		Channels: []Channel{{ID: "ch_c"}, {ID: "ch_a"}, {ID: "ch_b"}},
		Devices: []DeviceInstance{
			{ID: "dev_c", ChannelID: "ch_c"},
			{ID: "dev_a", ChannelID: "ch_a"},
			{ID: "dev_b", ChannelID: "ch_b"},
		},
	}
	newBundle := &Bundle{
		Channels: []Channel{{ID: "ch_b", Name: "changed"}, {ID: "ch_c", Name: "changed"}, {ID: "ch_a", Name: "changed"}},
		Devices: []DeviceInstance{
			{ID: "dev_b", ChannelID: "ch_b", Name: "changed"},
			{ID: "dev_c", ChannelID: "ch_c", Name: "changed"},
			{ID: "dev_a", ChannelID: "ch_a", Name: "changed"},
		},
	}

	plan := Diff(oldBundle, newBundle)
	assertChangeSet(t, "channels", plan.Channels, nil, []string{"ch_a", "ch_b", "ch_c"}, nil)
	assertChangeSet(t, "devices", plan.Devices, nil, []string{"dev_a", "dev_b", "dev_c"}, nil)
	assertStrings(t, "affected_channels", plan.AffectedChannels, []string{"ch_a", "ch_b", "ch_c"})
}

func TestDiffNilBundles(t *testing.T) {
	if got := Diff(nil, nil); !reflect.DeepEqual(got, Plan{}) {
		t.Fatalf("Diff(nil, nil) = %+v, want the zero Plan", got)
	}

	base := diffTestBundle()
	added := Diff(nil, base)
	assertChangeSet(t, "channels", added.Channels, []string{"ch_a", "ch_b"}, nil, nil)
	assertChangeSet(t, "devices", added.Devices, []string{"dev_a", "dev_b"}, nil, nil)
	assertChangeSet(t, "forward_targets", added.ForwardTargets, []string{"fwd_a"}, nil, nil)
	assertStrings(t, "affected_channels", added.AffectedChannels, []string{"ch_a", "ch_b"})
	if !added.RulesChanged || !added.ScriptsChanged || !added.ModbusSlaveChanged {
		t.Fatalf("Diff(nil, base) did not report global additions: %+v", added)
	}

	removed := Diff(base, nil)
	assertChangeSet(t, "channels", removed.Channels, nil, nil, []string{"ch_a", "ch_b"})
	assertChangeSet(t, "devices", removed.Devices, nil, nil, []string{"dev_a", "dev_b"})
	assertChangeSet(t, "forward_targets", removed.ForwardTargets, nil, nil, []string{"fwd_a"})
	assertStrings(t, "affected_channels", removed.AffectedChannels, []string{"ch_a", "ch_b"})
	if !removed.RulesChanged || !removed.ScriptsChanged || !removed.ModbusSlaveChanged {
		t.Fatalf("Diff(base, nil) did not report global removals: %+v", removed)
	}
}
