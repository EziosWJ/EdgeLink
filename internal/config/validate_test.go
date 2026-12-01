package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func example(t *testing.T) *Bundle {
	t.Helper()
	b, err := Load("../../examples/basic-config.json")
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func fixture(t *testing.T) *Bundle {
	t.Helper()
	b := example(t)
	tpl := &b.Templates[0]
	tpl.ControlTemplates = []ControlTemplate{{
		ID: "ctrl_set", Params: []ControlParam{{Name: "value", Type: "uint16", Required: true}},
		Preconditions: []Condition{{Op: "lt", Point: "pt_voltage", Value: json.RawMessage("300")}},
		Steps:         []ControlStep{{ID: "step_write", Type: "modbus_write", FunctionCode: 6, Address: intPtr(20), ValueExpr: "params.value"}},
	}}
	b.Devices[0].Overrides = &Overrides{
		TaskIntervalsMS: map[string]int{"task_read": 500},
		PointHistory:    map[string]History{"pt_voltage": {Policy: "on_change"}},
	}
	b.Rules = []Rule{{
		ID: "rule_check", Type: "trigger_control", TargetDeviceID: "dev_meter",
		When:              Condition{Op: "not", Children: []Condition{{Op: "changed", Point: "dev_meter.pt_voltage"}}},
		ControlTemplateID: "ctrl_set", Params: map[string]json.RawMessage{"value": json.RawMessage("1")},
	}}
	b.Scripts = []Script{{ID: "scr_transform", Source: "return 1"}}
	b.ForwardTargets = []ForwardTarget{{
		ID: "fwd_http", Type: "http", Points: []string{"dev_meter.pt_voltage"},
		TransformScriptID: "scr_transform", HTTP: &HTTP{URL: "http://localhost"},
		Queue: ForwardQueue{MaxBytes: 8 << 20},
	}}
	b.System.HistoryMaxMB = 16
	b.System.ForwardQueueMaxMB = 8
	b.ModbusSlave.Enabled = true
	b.ModbusSlave.ListenAddr = "127.0.0.1:0"
	b.ModbusSlave.Mappings = []SlaveMapping{
		{ID: "map_read", RegisterType: "holding", Address: 0, DataType: "uint32", Access: "ro", SourcePoint: "dev_meter.pt_counter"},
		{ID: "map_write", RegisterType: "holding", Address: 2, DataType: "uint16", Access: "wo",
			ControlBinding: &ControlBinding{DeviceID: "dev_meter", ControlTemplateID: "ctrl_set", ParamName: "value", StatusRegister: intPtr(65535)}},
		{ID: "map_input", RegisterType: "input", Address: 0, DataType: "uint16", Access: "ro", SourcePoint: "dev_meter.pt_voltage"},
	}
	return b
}

func TestValidConfiguration(t *testing.T) {
	for _, b := range []*Bundle{example(t), fixture(t)} {
		if issues := b.Validate(); len(issues) != 0 {
			t.Fatalf("unexpected issues: %+v", issues)
		}
	}
}

func TestValidBoundaryConfiguration(t *testing.T) {
	b := fixture(t)
	b.Channels = append(b.Channels, b.Channels[0])
	b.Channels[1].ID = "ch_secondary"
	b.Channels[1].Mode = "rtu"
	b.Channels[1].Network = nil
	b.Channels[1].Serial = &Serial{Device: "/dev/ttyS1", BaudRate: 9600, DataBits: 8, Parity: "N", StopBits: 1}
	b.Devices[0].SlaveID = 247
	other := b.Devices[0]
	other.ID, other.ChannelID = "dev_secondary", "ch_secondary"
	b.Devices = append(b.Devices, other)
	m := &b.ModbusSlave.Mappings[1]
	m.Access, m.SourcePoint = "rw", "dev_secondary.pt_voltage"
	m.ControlBinding.StatusRegister = nil
	b.ModbusSlave.StatusBaseAddress = intPtr(3)
	if issues := b.Validate(); len(issues) != 0 {
		t.Fatalf("valid boundary configuration rejected: %+v", issues)
	}

	b.ModbusSlave.StatusBaseAddress = intPtr(2)
	assertIssue(t, b.Validate(), "status_overlap", "modbus_slave.mappings[1].control_binding.status_register", "error")

	b.ModbusSlave.StatusBaseAddress = intPtr(65535)
	another := *m
	another.ID, another.Address = "map_other", 3
	b.ModbusSlave.Mappings = append(b.ModbusSlave.Mappings, another)
	assertIssue(t, b.Validate(), "address_range", "modbus_slave.mappings[3].control_binding.status_register", "error")
}

func TestControlScriptBinding(t *testing.T) {
	b := fixture(t)
	tpl := &b.Templates[0]
	tpl.Scripts = []Script{{ID: "scr_ctrl", Enabled: true, Trigger: &ScriptTrigger{Mode: "on_control"}, Source: "return"}}
	ctrl := &tpl.ControlTemplates[0]
	ctrl.ScriptID, ctrl.Steps = "scr_ctrl", nil
	if issues := b.Validate(); len(issues) != 0 {
		t.Fatalf("valid script-orchestrated control rejected: %+v", issues)
	}

	ctrl.ScriptID = "scr_missing"
	assertIssue(t, b.Validate(), "missing_reference", "templates[0].control_templates[0].script_id", "error")

	tpl.Scripts[0].Enabled = false
	ctrl.ScriptID = "scr_ctrl"
	assertIssue(t, b.Validate(), "script_binding", "templates[0].control_templates[0].script_id", "error")

	tpl.Scripts[0].Enabled = true
	ctrl.Steps = []ControlStep{{ID: "step_write", Type: "modbus_write", FunctionCode: 6, Address: intPtr(20), ValueExpr: "params.value"}}
	assertIssue(t, b.Validate(), "script_binding", "templates[0].control_templates[0].script_id", "error")

	ctrl.ScriptID, ctrl.Steps = "", nil
	assertIssue(t, b.Validate(), "control_steps", "templates[0].control_templates[0].steps", "error")
}

func TestCollectsIndependentIssues(t *testing.T) {
	b := fixture(t)
	b.Devices[0].SlaveID = -1
	b.Templates[0].Tasks[0].Quantity = 126
	b.ForwardTargets[0].Queue.MaxBytes++
	issues := b.Validate()
	assertIssue(t, issues, "slave_id_range", "devices[0].slave_id", "error")
	assertIssue(t, issues, "read_quantity", "templates[0].tasks[0].quantity", "error")
	assertIssue(t, issues, "quota_exceeded", "forward_targets", "warning")
}

func TestValidationFailures(t *testing.T) {
	tests := []struct {
		name, code, path string
		change           func(*Bundle)
	}{
		{"invalid id", "invalid_id", "channels[0].id", func(b *Bundle) { b.Channels[0].ID = "X" }},
		{"duplicate id", "duplicate_id", "channels[1].id", func(b *Bundle) { b.Channels = append(b.Channels, b.Channels[0]) }},
		{"duplicate template key", "duplicate_id", "templates[1].id", func(b *Bundle) { b.Templates = append(b.Templates, b.Templates[0]) }},
		{"duplicate physical and virtual id", "duplicate_id", "templates[0].virtual_points[0].id", func(b *Bundle) { b.Templates[0].VirtualPoints[0].ID = "pt_voltage" }},
		{"slave zero", "slave_id_range", "devices[0].slave_id", func(b *Bundle) { b.Devices[0].SlaveID = 0 }},
		{"slave reserved", "slave_id_range", "devices[0].slave_id", func(b *Bundle) { b.Devices[0].SlaveID = 248 }},
		{"duplicate slave", "duplicate_slave_id", "devices[1].slave_id", func(b *Bundle) {
			d := b.Devices[0]
			d.ID = "dev_other"
			b.Devices = append(b.Devices, d)
		}},
		{"missing channel", "missing_reference", "devices[0].channel_id", func(b *Bundle) { b.Devices[0].ChannelID = "ch_other" }},
		{"missing exact template", "missing_reference", "devices[0].template_version", func(b *Bundle) { b.Devices[0].TemplateVersion = "2.0.0" }},
		{"missing task", "missing_reference", "templates[0].points[0].task_id", func(b *Bundle) { b.Templates[0].Points[0].TaskID = "task_other" }},
		{"missing nested point", "missing_reference", "rules[0].when.children[0].point", func(b *Bundle) { b.Rules[0].When.Children[0].Point = "pt_voltage" }},
		{"missing override", "missing_reference", `devices[0].overrides.task_intervals_ms["task_bad"]`, func(b *Bundle) { b.Devices[0].Overrides.TaskIntervalsMS["task_bad"] = 500 }},
		{"missing dependency", "missing_reference", "templates[0].virtual_points[0].depends_on[0]", func(b *Bundle) { b.Templates[0].VirtualPoints[0].DependsOn[0] = "pt_missing" }},
		{"missing transform script", "missing_reference", "forward_targets[0].transform_script_id", func(b *Bundle) { b.Scripts = nil }},
		{"missing trigger point", "missing_reference", "forward_targets[0].trigger.on_change_points[0]", func(b *Bundle) { b.ForwardTargets[0].Trigger.OnChangePoints = []string{"dev_missing.pt_voltage"} }},
		{"missing script point", "missing_reference", "scripts[0].trigger.points[0]", func(b *Bundle) {
			b.Scripts[0].Trigger = &ScriptTrigger{Mode: "on_point_change", Points: []string{"dev_meter.pt_missing"}}
		}},
		{"missing mapping source", "missing_reference", "modbus_slave.mappings[0].source_point", func(b *Bundle) { b.ModbusSlave.Mappings[0].SourcePoint = "" }},
		{"no binding", "write_binding", "modbus_slave.mappings[1].control_binding", func(b *Bundle) { b.ModbusSlave.Mappings[1].ControlBinding = nil }},
		{"unknown control", "missing_reference", "modbus_slave.mappings[1].control_binding.control_template_id", func(b *Bundle) { b.ModbusSlave.Mappings[1].ControlBinding.ControlTemplateID = "ctrl_missing" }},
		{"unknown param", "missing_reference", "modbus_slave.mappings[1].control_binding.param_name", func(b *Bundle) { b.ModbusSlave.Mappings[1].ControlBinding.ParamName = "missing" }},
		{"binding param type", "write_binding", "modbus_slave.mappings[1].control_binding.param_name", func(b *Bundle) { b.ModbusSlave.Mappings[1].DataType = "int16" }},
		{"input write", "invalid_access", "modbus_slave.mappings[2].access", func(b *Bundle) { b.ModbusSlave.Mappings[2].Access = "rw" }},
		{"read only binding", "invalid_access", "modbus_slave.mappings[1].control_binding", func(b *Bundle) { b.ModbusSlave.Mappings[1].Access = "ro" }},
		{"read write needs source", "missing_reference", "modbus_slave.mappings[1].source_point", func(b *Bundle) { b.ModbusSlave.Mappings[1].Access = "rw" }},
		{"mapping overlap", "mapping_overlap", "modbus_slave.mappings[1].address", func(b *Bundle) { b.ModbusSlave.Mappings[1].Address = 1 }},
		{"status zero overlap", "status_overlap", "modbus_slave.mappings[1].control_binding.status_register", func(b *Bundle) { b.ModbusSlave.Mappings[1].ControlBinding.StatusRegister = intPtr(0) }},
		{"status input overlap", "status_overlap", "modbus_slave.mappings[1].control_binding.status_register", func(b *Bundle) {
			b.ModbusSlave.Mappings[2].Address = 20
			b.ModbusSlave.Mappings[1].ControlBinding.StatusRegister = intPtr(20)
		}},
		{"mapping address overflow", "address_range", "modbus_slave.mappings[0].address", func(b *Bundle) { b.ModbusSlave.Mappings[0].Address = 65535 }},
		{"history quota", "quota_minimum", "system.history_max_mb", func(b *Bundle) { b.System.HistoryMaxMB = 15 }},
		{"queue quota", "quota_minimum", "system.forward_queue_max_mb", func(b *Bundle) { b.System.ForwardQueueMaxMB = 7 }},
		{"queue warning", "quota_exceeded", "forward_targets", func(b *Bundle) { b.ForwardTargets[0].Queue.MaxBytes++ }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := fixture(t)
			tt.change(b)
			issues := b.Validate()
			severity := "error"
			if tt.code == "quota_exceeded" {
				severity = "warning"
			}
			assertIssue(t, issues, tt.code, tt.path, severity)
		})
	}
}

func assertIssue(t *testing.T, issues []Issue, code, path, severity string) {
	t.Helper()
	for _, issue := range issues {
		if issue.Code == code && issue.Path == path && issue.Severity == severity && issue.Message != "" {
			return
		}
	}
	t.Fatalf("missing %s %s at %s in %+v", severity, code, path, issues)
}

func TestAddressBounds(t *testing.T) {
	tests := []struct {
		name, dataType, code       string
		fc, start, qty, addr, size int
	}{
		{"register max", "uint64", "", 3, 65411, 125, 65532, 0},
		{"register above max", "uint16", "read_quantity", 4, 0, 126, 0, 0},
		{"coil max", "bool", "", 1, 63536, 2000, 65535, 0},
		{"discrete above max", "bool", "read_quantity", 2, 0, 2001, 0, 0},
		{"incompatible coil type", "uint16", "invalid_data_type", 2, 0, 1, 0, 0},
		{"invalid read function", "uint16", "read_function", 6, 0, 1, 0, 0},
		{"empty read", "uint16", "read_quantity", 3, 0, 0, 0, 0},
		{"read wraps", "uint16", "address_range", 3, 65535, 2, 65535, 0},
		{"start below", "uint16", "point_bounds", 3, 1, 1, 0, 0},
		{"exclusive end", "uint16", "point_bounds", 3, 0, 1, 1, 0},
		{"multi register spills", "float64", "point_bounds", 3, 10, 4, 11, 0},
		{"odd string fits", "string", "", 4, 10, 2, 10, 3},
		{"odd string spills", "string", "point_bounds", 4, 10, 1, 10, 3},
		{"empty string", "string", "invalid_data_type", 4, 0, 1, 0, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := example(t)
			tpl := &b.Templates[0]
			tpl.Tasks[0].FunctionCode, tpl.Tasks[0].StartAddress, tpl.Tasks[0].Quantity = tt.fc, tt.start, tt.qty
			tpl.Points = tpl.Points[:1]
			tpl.Points[0].Address, tpl.Points[0].DataType, tpl.Points[0].ByteLen = tt.addr, tt.dataType, tt.size
			issues := b.Validate()
			if tt.code == "" {
				if len(issues) != 0 {
					t.Fatalf("unexpected issues: %+v", issues)
				}
				return
			}
			for _, issue := range issues {
				if issue.Code == tt.code {
					return
				}
			}
			t.Fatalf("missing %s in %+v", tt.code, issues)
		})
	}
}

func TestVirtualPointGraph(t *testing.T) {
	for _, tc := range []struct {
		name, dependency string
		cyclic, cross    bool
	}{
		{"chain", "pt_voltage", false, false},
		{"self loop", "vpt_next", true, false},
		{"indirect loop", "vpt_high_voltage", true, false},
		{"cross device loop", "dev_other.vpt_high_voltage", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := example(t)
			if tc.cross {
				d := b.Devices[0]
				d.ID, d.SlaveID = "dev_other", 2
				b.Devices = append(b.Devices, d)
				b.Templates[0].VirtualPoints[0].DependsOn = []string{"dev_meter.vpt_next"}
			} else {
				b.Templates[0].VirtualPoints[0].DependsOn = []string{"vpt_next"}
			}
			b.Templates[0].VirtualPoints = append(b.Templates[0].VirtualPoints,
				VirtualPoint{ID: "vpt_next", DataType: "bool", DependsOn: []string{tc.dependency}})
			issues := b.Validate()
			for _, i := range issues {
				if i.Code == "virtual_cycle" && tc.cyclic {
					return
				}
			}
			if tc.cyclic || len(issues) != 0 {
				t.Fatalf("cycle expected: %v, got %+v", tc.cyclic, issues)
			}
		})
	}
}

func TestTemplateUpgrade(t *testing.T) {
	published := fixture(t)
	candidate := fixture(t)
	candidate.Templates = append(candidate.Templates, fixture(t).Templates[0])
	next := &candidate.Templates[1]
	next.Version = "1.1.0"
	candidate.Devices[0].TemplateVersion = next.Version
	if issues := candidate.ValidateUpgrade(published); len(issues) != 0 {
		t.Fatalf("compatible upgrade rejected: %+v", issues)
	}

	next.Points[0].DataType = "int16"
	issues := candidate.ValidateUpgrade(published)
	assertIssue(t, issues, "incompatible_template", `devices[0].overrides.point_history["pt_voltage"]`, "error")
	assertIssue(t, issues, "incompatible_template", "rules[0].when.children[0].point", "error")
	assertIssue(t, issues, "incompatible_template", "forward_targets[0].points[0]", "error")
	assertIssue(t, issues, "incompatible_template", "modbus_slave.mappings[2].source_point", "error")

	next.ControlTemplates[0].Params[0].Type = "int16"
	issues = candidate.ValidateUpgrade(published)
	assertIssue(t, issues, "incompatible_template", "rules[0].control_template_id", "error")
	assertIssue(t, issues, "incompatible_template", "modbus_slave.mappings[1].control_binding.control_template_id", "error")

	next.ControlTemplates = nil
	issues = candidate.ValidateUpgrade(published)
	assertIssue(t, issues, "missing_reference", "modbus_slave.mappings[1].control_binding.control_template_id", "error")
}

func TestJSONLoadAndRedaction(t *testing.T) {
	b := fixture(t)
	b.ForwardTargets[0].HTTP = &HTTP{URL: "http://user:http-secret@localhost", Headers: map[string]string{
		"aUtHoRiZaTiOn": "bearer-secret", "Proxy-Authorization": "proxy-secret", "Content-Type": "application/json",
	}}
	b.ForwardTargets = append(b.ForwardTargets, ForwardTarget{ID: "fwd_mqtt", Type: "mqtt",
		MQTT: &MQTT{Broker: "tcp://user:broker-secret@localhost", Password: "mqtt-secret"}})
	b.Templates[0].Points[0].MinValid = json.RawMessage("9007199254740993")
	redacted, err := b.Export()
	if err != nil {
		t.Fatal(err)
	}
	plain, err := b.Export(false)
	if err != nil {
		t.Fatal(err)
	}
	explicitRedaction, err := b.Export(true)
	if err != nil || string(explicitRedaction) != string(redacted) {
		t.Fatalf("explicit redaction differs from the default: %v", err)
	}
	for _, secret := range []string{"http-secret", "bearer-secret", "proxy-secret", "broker-secret", "mqtt-secret"} {
		if strings.Contains(string(redacted), secret) || !strings.Contains(string(plain), secret) {
			t.Errorf("credential lost or leaked: %q", secret)
		}
	}
	path := filepath.Join(t.TempDir(), "bundle.json")
	if _, err := Load(path); err == nil {
		t.Fatal("missing file was accepted")
	}
	for _, invalid := range []string{"null", "{", "{} {}"} {
		if err := os.WriteFile(path, []byte(invalid), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(path); err == nil {
			t.Fatalf("accepted invalid bundle %q", invalid)
		}
	}
	if err := os.WriteFile(path, redacted, 0600); err != nil {
		t.Fatal(err)
	}
	got, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	http := got.ForwardTargets[0].HTTP
	if got.ForwardTargets[1].MQTT.Password != "***" || http.Headers["aUtHoRiZaTiOn"] != "***" ||
		http.Headers["Content-Type"] != "application/json" || string(got.Templates[0].Points[0].MinValid) != "9007199254740993" {
		t.Fatalf("unexpected redacted object: %+v", got)
	}
}

func TestConditionJSONSingleChild(t *testing.T) {
	var c Condition
	err := json.Unmarshal([]byte(`{"op":"not","children":{"op":"eq","point":"pt_voltage","value":9007199254740993}}`), &c)
	if err != nil || c.Op != "not" || len(c.Children) != 1 || c.Children[0].Point != "pt_voltage" ||
		string(c.Children[0].Value) != "9007199254740993" {
		t.Fatalf("unexpected condition %+v, error %v", c, err)
	}
}

func intPtr(value int) *int { return &value }
