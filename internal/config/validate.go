package config

import (
	"encoding/hex"
	"fmt"
	"maps"
	"math/big"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strings"
)

// Issue describes a publish error or a non-blocking warning.
type Issue struct {
	Code     string `json:"code"`
	Path     string `json:"path"`
	Message  string `json:"message"`
	Severity string `json:"severity"`
}

const addressSpace = 1 << 16

var (
	stableID = regexp.MustCompile(`^[a-z][a-z0-9_-]{1,63}$`)
	semver   = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-((0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)(\.(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?(\+[0-9A-Za-z-]+(\.[0-9A-Za-z-]+)*)?$`)
)

// Validate checks a single draft, collecting errors and warnings in one pass.
func (b Bundle) Validate() []Issue {
	return b.ValidateUpgrade(nil)
}

// ValidateUpgrade also compares references against the published versions of devices
// whose template key changes. Pass nil for an initial publication.
func (b Bundle) ValidateUpgrade(published *Bundle) []Issue {
	v := validator{
		templates: make(map[templateKey]*templateIndex),
		devices:   make(map[string]*templateIndex),
		upgraded:  make(map[string]*templateIndex),
	}
	if b.SchemaVersion != 1 {
		v.fail("schema_version", "schema_version", "expected schema version 1")
	}
	channels := make(map[string]bool)
	for i, channel := range b.Channels {
		path := item("channels", i)
		v.id(channel.ID, path+".id", channels)
		v.channel(channel, path)
	}
	for i := range b.Templates {
		tpl := &b.Templates[i]
		path := item("templates", i)
		key := templateKey{tpl.ID, tpl.Version}
		v.id(tpl.ID, path+".id", nil)
		if !semver.MatchString(tpl.Version) {
			v.fail("invalid_version", path+".version", "expected a semantic version")
		}
		if v.templates[key] != nil {
			v.fail("duplicate_id", path+".id", "duplicate template %q at version %q", key.id, key.version)
		} else {
			v.templates[key] = indexTemplate(tpl, path)
		}
	}
	v.indexDevices(b.Devices, channels, published)
	for i := range b.Templates {
		v.template(&b.Templates[i], item("templates", i))
	}
	v.virtualGraph(b.Templates, b.Devices)
	v.rules(b.Rules, nil, "rules")
	scripts := v.scripts(b.Scripts, nil, "scripts")
	v.forward(b.ForwardTargets, scripts)
	v.slave(b.ModbusSlave)
	v.forwardingServices(&b)
	v.quotas(b.System, b.ForwardTargets)
	return v.issues
}

type templateKey struct{ id, version string }

func keyOf(d DeviceInstance) templateKey {
	return templateKey{d.TemplateID, d.TemplateVersion}
}

type pointInfo struct {
	dataType string
	virtual  bool
}

type templateIndex struct {
	template *DeviceTemplate
	path     string
	tasks    map[string]*Task
	points   map[string]pointInfo
	controls map[string]*ControlTemplate
}

func indexTemplate(t *DeviceTemplate, path string) *templateIndex {
	idx := &templateIndex{
		template: t, path: path,
		tasks: make(map[string]*Task), points: make(map[string]pointInfo),
		controls: make(map[string]*ControlTemplate),
	}
	for i := range t.Tasks {
		task := &t.Tasks[i]
		idx.tasks[task.ID] = task
	}
	for _, p := range t.Points {
		idx.points[p.ID] = pointInfo{dataType: p.DataType}
	}
	for _, p := range t.VirtualPoints {
		idx.points[p.ID] = pointInfo{dataType: p.DataType, virtual: true}
	}
	for i := range t.ControlTemplates {
		c := &t.ControlTemplates[i]
		idx.controls[c.ID] = c
	}
	return idx
}

type validator struct {
	issues    []Issue
	templates map[templateKey]*templateIndex
	devices   map[string]*templateIndex
	upgraded  map[string]*templateIndex // indexed by device ID, values from the published bundle
}

func item(path string, i int) string { return fmt.Sprintf("%s[%d]", path, i) }

func (v *validator) fail(code, path, message string, args ...any) {
	v.issues = append(v.issues, Issue{Code: code, Path: path, Message: fmt.Sprintf(message, args...), Severity: "error"})
}

func (v *validator) id(id, path string, seen map[string]bool) {
	if !stableID.MatchString(id) {
		v.fail("invalid_id", path, "ID must match %s", stableID)
	}
	if seen != nil {
		if seen[id] {
			v.fail("duplicate_id", path, "duplicate ID %q", id)
		}
		seen[id] = true
	}
}

func (v *validator) channel(c Channel, path string) {
	switch c.Mode {
	case "rtu":
		if c.Serial == nil || c.Network != nil {
			v.fail("channel_transport", path, "RTU requires serial settings with network unset")
		}
	case "tcp", "rtu_over_tcp", "rtu_over_udp":
		if c.Network == nil || c.Serial != nil {
			v.fail("channel_transport", path, "%s requires network settings with serial unset", c.Mode)
		}
	default:
		v.fail("channel_transport", path+".mode", "unsupported channel mode %q", c.Mode)
	}
	if s := c.Serial; s != nil {
		if s.Parity != "N" && s.Parity != "E" && s.Parity != "O" {
			v.fail("serial_setting", path+".serial.parity", "parity must be N, E or O")
		}
		if s.DataBits != 7 && s.DataBits != 8 {
			v.fail("serial_setting", path+".serial.data_bits", "data bits must be 7 or 8")
		}
		if s.StopBits != 1 && s.StopBits != 2 {
			v.fail("serial_setting", path+".serial.stop_bits", "stop bits must be 1 or 2")
		}
	}
	if gap := c.Timing.InterTxGapMS; gap != nil && (*gap < 0 || *gap > 10000) {
		v.fail("timing_range", path+".timing.inter_tx_gap_ms", "inter-transaction gap must be in 0..10000")
	}
	if retries := c.Timing.ReadRetries; retries != nil && (*retries < 0 || *retries > 5) {
		v.fail("timing_range", path+".timing.read_retries", "read retries must be in 0..5")
	}
}

func (v *validator) indexDevices(devices []DeviceInstance, channels map[string]bool, published *Bundle) {
	previous := make(map[string]templateKey)
	packages := map[string]DeviceInstance{}
	publishedTemplates := make(map[templateKey]*DeviceTemplate)
	if published != nil {
		for _, d := range published.Devices {
			previous[d.ID] = keyOf(d)
			packages[d.ID] = d
		}
		for i := range published.Templates {
			t := &published.Templates[i]
			publishedTemplates[templateKey{t.ID, t.Version}] = t
		}
	}
	type station struct {
		channel string
		slaveID int
	}
	stations := make(map[station]bool)
	ids := make(map[string]bool)
	oldIndexes := make(map[templateKey]*templateIndex)
	for i, d := range devices {
		path := item("devices", i)
		v.id(d.ID, path+".id", ids)
		if !channels[d.ChannelID] {
			v.fail("missing_reference", path+".channel_id", "unknown channel %q", d.ChannelID)
		}
		if d.SlaveID < 1 || d.SlaveID > 247 {
			v.fail("slave_id_range", path+".slave_id", "slave ID must be in 1..247")
		}
		s := station{d.ChannelID, d.SlaveID}
		if stations[s] {
			v.fail("duplicate_slave_id", path+".slave_id", "slave ID %d is already used on channel %q", d.SlaveID, d.ChannelID)
		}
		stations[s] = true
		key := keyOf(d)
		idx := v.templates[key]
		v.devices[d.ID] = idx
		if d.PackageVersion != "" {
			if !semver.MatchString(d.PackageVersion) || d.StateVersion < 1 {
				v.fail("package_version", path, "invalid package or state version")
			}
			for j, m := range d.StateRenames {
				if m.Script == "" || m.From == "" || m.To == "" || m.From == m.To {
					v.fail("migration", item(path+".state_renames", j), "invalid state rename")
				}
			}
			if old := packages[d.ID]; idx != nil && old.PackageVersion == d.PackageVersion && (!reflect.DeepEqual(idx.template, publishedTemplates[previous[d.ID]]) || old.StateVersion != d.StateVersion || !reflect.DeepEqual(old.StateRenames, d.StateRenames)) {
				v.fail("package_conflict", path+".package_version", "same package version has different content")
			}
		} else if d.StateVersion != 0 || len(d.StateRenames) != 0 {
			v.fail("migration", path, "state migration requires a versioned package")
		}
		if idx == nil {
			v.fail("missing_reference", path+".template_version", "unknown template %q version %q", key.id, key.version)
		}
		if oldKey, exists := previous[d.ID]; exists && oldKey != key {
			if old := publishedTemplates[oldKey]; old != nil {
				if oldIndexes[oldKey] == nil {
					oldIndexes[oldKey] = indexTemplate(old, "")
				}
				v.upgraded[d.ID] = oldIndexes[oldKey]
			} else {
				v.fail("incompatible_template", path+".template_version", "published template %q version %q is unavailable", oldKey.id, oldKey.version)
			}
		}
	}
	for i, d := range devices {
		if idx := v.devices[d.ID]; idx != nil && d.Overrides != nil {
			v.overrides(d, idx, item("devices", i)+".overrides")
		}
	}
}

func (v *validator) overrides(d DeviceInstance, tpl *templateIndex, path string) {
	for _, id := range slices.Sorted(maps.Keys(d.Overrides.TaskIntervalsMS)) {
		field := fmt.Sprintf("%s.task_intervals_ms[%q]", path, id)
		if tpl.tasks[id] == nil {
			v.fail("missing_reference", field, "unknown task %q", id)
		} else if old := v.upgraded[d.ID]; old != nil && old.tasks[id] != nil && old.tasks[id].Mode != tpl.tasks[id].Mode {
			v.fail("incompatible_template", field, "task %q changes its mode", id)
		}
		if d.Overrides.TaskIntervalsMS[id] <= 0 {
			v.fail("interval_range", field, "overridden interval must be positive")
		}
	}
	for _, id := range slices.Sorted(maps.Keys(d.Overrides.PointHistory)) {
		field := fmt.Sprintf("%s.point_history[%q]", path, id)
		v.pointRef(d.ID+"."+id, field, nil)
		v.history(d.Overrides.PointHistory[id], field)
	}
}

func (v *validator) template(t *DeviceTemplate, path string) {
	local := v.templates[templateKey{t.ID, t.Version}]
	if local.template != t {
		local = indexTemplate(t, path)
	}
	tasks := make(map[string]bool)
	points := make(map[string]bool)
	controls := make(map[string]bool)
	for i, task := range t.Tasks {
		p := item(path+".tasks", i)
		v.id(task.ID, p+".id", tasks)
		v.task(task, p)
	}
	for i, point := range t.Points {
		p := item(path+".points", i)
		v.id(point.ID, p+".id", points)
		task := local.tasks[point.TaskID]
		if task == nil {
			v.fail("missing_reference", p+".task_id", "unknown task %q", point.TaskID)
		}
		v.point(point, task, p)
	}
	for i, point := range t.VirtualPoints {
		p := item(path+".virtual_points", i)
		v.id(point.ID, p+".id", points)
		if point.DataType != "string" && registerWidth(point.DataType, 0) == 0 {
			v.fail("invalid_data_type", p+".data_type", "unknown data type %q", point.DataType)
		}
		for j, ref := range point.DependsOn {
			v.pointRef(ref, item(p+".depends_on", j), local)
		}
		if point.History != nil {
			v.history(*point.History, p+".history")
		}
	}
	for i, c := range t.ControlTemplates {
		p := item(path+".control_templates", i)
		v.id(c.ID, p+".id", controls)
		params := make(map[string]bool)
		for j, param := range c.Params {
			field := item(p+".params", j) + ".name"
			if param.Name == "" || params[param.Name] {
				v.fail("control_param", field, "parameter name must be nonempty and unique")
			}
			params[param.Name] = true
		}
		for j, cond := range c.Preconditions {
			v.condition(cond, item(p+".preconditions", j), local)
		}
		v.controlSteps(c.Steps, local, p+".steps")
		v.controlSteps(c.CleanupSteps, local, p+".cleanup_steps")
		v.controlScript(t, c, p)
		if c.ShowAsQuery && !slices.ContainsFunc(c.Steps, func(step ControlStep) bool { return step.Type == "modbus_read" }) {
			v.fail("query_read", p+".show_as_query", "a query requires a modbus_read step in the main sequence")
		}
	}
	v.rules(t.Rules, local, path+".rules")
	v.scripts(t.Scripts, local, path+".scripts")
}

func (v *validator) task(t Task, path string) {
	switch t.Mode {
	case "periodic":
		if t.IntervalMS <= 0 {
			v.fail("interval_range", path+".interval_ms", "periodic tasks require a positive interval")
		}
	case "conditional", "event":
	default:
		v.fail("task_mode", path+".mode", "unsupported task mode %q", t.Mode)
	}
	var limit int
	switch t.FunctionCode {
	case 1, 2:
		limit = 2000
	case 3, 4:
		limit = 125
	default:
		v.fail("read_function", path+".function_code", "read function code must be in 1..4")
	}
	if t.Quantity < 1 || (limit != 0 && t.Quantity > limit) {
		v.fail("read_quantity", path+".quantity", "invalid read quantity %d for function code %d", t.Quantity, t.FunctionCode)
	}
	if t.StartAddress < 0 || t.StartAddress >= addressSpace || t.Quantity > addressSpace-t.StartAddress {
		v.fail("address_range", path+".start_address", "read interval exceeds the 16-bit address space")
	}
}

func registerWidth(dataType string, byteLen int) int {
	switch dataType {
	case "bool", "int16", "uint16":
		return 1
	case "int32", "uint32", "float32":
		return 2
	case "int64", "uint64", "float64":
		return 4
	case "string":
		if byteLen > 0 {
			return 1 + (byteLen-1)/2
		}
	}
	return 0
}

func (v *validator) byteOrder(order, path string) {
	switch order {
	case "", "ABCD", "CDAB", "BADC", "DCBA":
	default:
		v.fail("byte_order", path, "unsupported byte order %q", order)
	}
}

func (v *validator) point(p Point, task *Task, path string) {
	width := registerWidth(p.DataType, p.ByteLen)
	bitRead := task != nil && (task.FunctionCode == 1 || task.FunctionCode == 2)
	if width == 0 || (bitRead && p.DataType != "bool") {
		v.fail("invalid_data_type", path+".data_type", "invalid data type %q or width for this read", p.DataType)
	}
	v.byteOrder(p.ByteOrder, path+".byte_order")
	if p.BitOffset != nil && (*p.BitOffset < 0 || *p.BitOffset > 15 || p.DataType != "bool" || bitRead) {
		v.fail("bit_offset", path+".bit_offset", "only register bool points accept bit offsets 0..15")
	}
	if p.Address < 0 || p.Address >= addressSpace || width > addressSpace-p.Address {
		v.fail("address_range", path+".address", "point interval exceeds the 16-bit address space")
	} else if task != nil && task.StartAddress >= 0 && task.StartAddress < addressSpace && task.Quantity > 0 &&
		(p.Address < task.StartAddress || p.Address-task.StartAddress > task.Quantity-width) {
		v.fail("point_bounds", path+".address", "point must fit within task %q", p.TaskID)
	}
	if p.History != nil {
		v.history(*p.History, path+".history")
	}
}

func (v *validator) history(h History, path string) {
	switch h.Policy {
	case "", "none", "periodic", "on_change", "deadband", "all", "on_event":
	default:
		v.fail("history_policy", path+".policy", "unsupported history policy %q", h.Policy)
	}
}

func (v *validator) pointRef(ref, path string, local *templateIndex) pointInfo {
	device, point, global := strings.Cut(ref, ".")
	target := local
	if global {
		target = v.devices[device]
	} else {
		point = ref
	}
	if target != nil {
		if p, exists := target.points[point]; exists {
			if global {
				if old := v.upgraded[device]; old != nil {
					if oldPoint, found := old.points[point]; found && oldPoint != p {
						v.fail("incompatible_template", path, "point %q changes its type or physical/virtual kind", ref)
					}
				}
			}
			return p
		}
	}
	v.fail("missing_reference", path, "unknown point %q", ref)
	return pointInfo{}
}

func (v *validator) condition(c Condition, path string, local *templateIndex) {
	switch c.Op {
	case "", "and", "or", "not":
		if c.Point != "" {
			v.pointRef(c.Point, path+".point", local)
		}
	default:
		v.pointRef(c.Point, path+".point", local)
	}
	for i, child := range c.Children {
		v.condition(child, item(path+".children", i), local)
	}
}

// controlScript requires exactly one orchestration form: a script binding or
// explicit steps. The script must be an enabled on_control script of the same
// template and is instantiated per device by the script runtime.
func (v *validator) controlScript(t *DeviceTemplate, c ControlTemplate, path string) {
	if c.ScriptID == "" {
		if len(c.Steps) == 0 {
			v.fail("control_steps", path+".steps", "control template requires at least one step or a script_id")
		}
		return
	}
	if len(c.Steps) != 0 || len(c.CleanupSteps) != 0 {
		v.fail("script_binding", path+".script_id", "a script-orchestrated control template cannot declare steps or cleanup_steps")
	}
	for _, script := range t.Scripts {
		if script.ID != c.ScriptID {
			continue
		}
		if !script.Enabled || script.Trigger == nil || script.Trigger.Mode != "on_control" {
			v.fail("script_binding", path+".script_id", "script %q must be enabled with an on_control trigger", c.ScriptID)
		}
		return
	}
	v.fail("missing_reference", path+".script_id", "unknown template script %q", c.ScriptID)
}

func (v *validator) controlSteps(steps []ControlStep, local *templateIndex, path string) {
	ids := make(map[string]bool)
	for i, step := range steps {
		p := item(path, i)
		v.id(step.ID, p+".id", ids)
		if step.Point != "" || (step.Type == "check_point" && step.Condition == nil) {
			v.pointRef(step.Point, p+".point", local)
		}
		if step.Condition != nil {
			v.condition(*step.Condition, p+".condition", local)
		}
		if step.Address != nil && (*step.Address < 0 || *step.Address >= addressSpace) {
			v.fail("address_range", p+".address", "step address must be in 0..65535")
		}
		if step.Type == "modbus_read" {
			v.controlRead(step, p)
		}
	}
}

func (v *validator) controlRead(step ControlStep, path string) {
	if step.FunctionCode != 3 && step.FunctionCode != 4 {
		v.fail("read_function", path+".function_code", "modbus_read requires function code 3 or 4")
	}
	if step.Address == nil {
		v.fail("address_range", path+".address", "modbus_read requires an address")
	}
	address := 0
	if step.Address != nil {
		address = *step.Address
	}
	if step.Quantity < 1 || step.Quantity > 125 || (address >= 0 && address < addressSpace && step.Quantity > addressSpace-address) {
		v.fail("read_quantity", path+".quantity", "register read must cover 1..125 registers within the address space")
	}
	if step.ReadRetries < 0 || step.ReadWindowMS < 0 || (step.ReadRetries > 0 && step.ReadWindowMS == 0) {
		v.fail("read_retry", path+".read_retries", "read retries must be nonnegative and require a positive read_window_ms")
	}
	if len(step.ReadFields) == 0 {
		v.fail("read_fields", path+".read_fields", "modbus_read requires at least one output field")
	}
	task := Task{ID: step.ID, StartAddress: address, Quantity: step.Quantity, FunctionCode: step.FunctionCode}
	ids := make(map[string]bool)
	for i, field := range step.ReadFields {
		p := item(path+".read_fields", i)
		v.id(field.ID, p+".id", ids)
		v.point(field, &task, p)
	}
}

func (v *validator) rules(rules []Rule, local *templateIndex, path string) {
	ids := make(map[string]bool)
	for i, rule := range rules {
		p := item(path, i)
		v.id(rule.ID, p+".id", ids)
		v.condition(rule.When, p+".when", local)
		target := local
		if rule.TargetDeviceID != "" {
			target = v.devices[rule.TargetDeviceID]
			if target == nil {
				v.fail("missing_reference", p+".target_device_id", "unknown device %q", rule.TargetDeviceID)
			}
		}
		switch rule.Type {
		case "conditional_task", "event_task":
			if target == nil || target.tasks[rule.TargetTaskID] == nil {
				v.fail("missing_reference", p+".target_task_id", "unknown target task %q", rule.TargetTaskID)
			} else if old := v.upgraded[rule.TargetDeviceID]; old != nil {
				if prev := old.tasks[rule.TargetTaskID]; prev != nil && prev.Mode != target.tasks[rule.TargetTaskID].Mode {
					v.fail("incompatible_template", p+".target_task_id", "target task %q changes its mode", rule.TargetTaskID)
				}
			}
		case "set_virtual_point":
			ref := v.pointRef(rule.TargetPoint, p+".target_point", local)
			if ref.dataType != "" && !ref.virtual {
				v.fail("invalid_target", p+".target_point", "rule may only write virtual points")
			}
		case "trigger_control":
			ctrl := v.controlRef(target, rule.TargetDeviceID, rule.ControlTemplateID, p+".control_template_id")
			if ctrl != nil {
				for _, name := range slices.Sorted(maps.Keys(rule.Params)) {
					if controlParam(ctrl, name) == nil {
						v.fail("missing_reference", fmt.Sprintf("%s.params[%q]", p, name), "unknown control parameter %q", name)
					}
				}
			}
		}
	}
}

func (v *validator) controlRef(target *templateIndex, device, id, path string) *ControlTemplate {
	var ctrl *ControlTemplate
	if target != nil {
		ctrl = target.controls[id]
	}
	if ctrl == nil {
		v.fail("missing_reference", path, "unknown control template %q", id)
		return nil
	}
	if old := v.upgraded[device]; old != nil {
		if prev := old.controls[id]; prev != nil && !compatibleControl(prev, ctrl) {
			v.fail("incompatible_template", path, "control template %q changes its parameter interface", id)
		}
	}
	return ctrl
}

func controlParam(ctrl *ControlTemplate, name string) *ControlParam {
	for i := range ctrl.Params {
		if ctrl.Params[i].Name == name {
			return &ctrl.Params[i]
		}
	}
	return nil
}

func compatibleControl(old, next *ControlTemplate) bool {
	for _, p := range old.Params {
		q := controlParam(next, p.Name)
		if q == nil || p.Type != q.Type || (!p.Required && q.Required) {
			return false
		}
	}
	for _, q := range next.Params {
		if q.Required && controlParam(old, q.Name) == nil {
			return false
		}
	}
	return true
}

func (v *validator) scripts(scripts []Script, local *templateIndex, path string) map[string]bool {
	ids := make(map[string]bool)
	for i, script := range scripts {
		p := item(path, i)
		v.id(script.ID, p+".id", ids)
		if script.Trigger != nil {
			for j, ref := range script.Trigger.Points {
				v.pointRef(ref, item(p+".trigger.points", j), local)
			}
		}
	}
	return ids
}

func (v *validator) forward(targets []ForwardTarget, scripts map[string]bool) {
	ids := make(map[string]bool)
	for i, t := range targets {
		p := item("forward_targets", i)
		v.id(t.ID, p+".id", ids)
		switch t.Type {
		case "mqtt", "http", "tcp_custom", "udp_custom":
		default:
			v.fail("forward_type", p+".type", "unsupported forward target type %q", t.Type)
		}
		for j, ref := range t.Points {
			v.pointRef(ref, item(p+".points", j), nil)
		}
		for j, ref := range t.Trigger.OnChangePoints {
			v.pointRef(ref, item(p+".trigger.on_change_points", j), nil)
		}
		if t.TransformScriptID != "" && !scripts[t.TransformScriptID] {
			v.fail("missing_reference", p+".transform_script_id", "unknown global script %q", t.TransformScriptID)
		}
		if t.Enabled {
			v.forwardTarget(t, p)
		}
	}
}

// forwardTarget checks the adapter-specific settings the runtime requires for
// an enabled target. Disabled drafts may keep incomplete targets.
func (v *validator) forwardTarget(t ForwardTarget, p string) {
	if t.Format != "" && t.Format != "json_default" {
		v.fail("forward_format", p+".format", "unsupported payload format %q", t.Format)
	}
	switch t.Trigger.Mode {
	case "", "periodic", "on_change", "event":
	default:
		v.fail("forward_trigger", p+".trigger.mode", "unsupported trigger mode %q", t.Trigger.Mode)
	}
	if t.Trigger.IntervalMS < 0 {
		v.fail("forward_trigger", p+".trigger.interval_ms", "interval cannot be negative")
	}
	queue := t.Queue
	if queue.MaxItems < 0 || queue.BatchSize < 0 || queue.RetryMinMS < 0 ||
		queue.RetryMaxMS < 0 || queue.MaxPayloadBytes < 0 {
		v.fail("forward_queue", p+".queue", "queue settings cannot be negative")
	}
	if queue.RetryMaxMS != 0 && queue.RetryMaxMS < queue.RetryMinMS {
		v.fail("forward_queue", p+".queue.retry_max_ms", "retry max cannot be less than retry min")
	}
	switch t.Type {
	case "mqtt":
		if t.MQTT == nil {
			v.fail("forward_config", p+".mqtt", "mqtt target requires mqtt settings")
			return
		}
		if strings.TrimSpace(t.MQTT.Broker) == "" {
			v.fail("forward_config", p+".mqtt.broker", "broker is required")
		}
		if strings.TrimSpace(t.MQTT.Topic) == "" {
			v.fail("forward_config", p+".mqtt.topic", "topic is required")
		}
		if t.MQTT.QoS < 0 || t.MQTT.QoS > 2 {
			v.fail("forward_config", p+".mqtt.qos", "qos must be 0, 1 or 2")
		}
		if t.MQTT.ControlAckTopic != "" && t.MQTT.ControlSubTopic == "" {
			v.fail("forward_config", p+".mqtt.control_ack_topic", "an ack topic requires a control subscription topic")
		}
	case "http":
		if t.HTTP == nil || strings.TrimSpace(t.HTTP.URL) == "" {
			v.fail("forward_config", p+".http.url", "url is required")
			return
		}
		parsed, err := url.Parse(t.HTTP.URL)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			v.fail("forward_config", p+".http.url", "expected an http or https URL")
		}
		switch strings.ToUpper(t.HTTP.Method) {
		case "", "GET", "POST", "PUT", "PATCH", "DELETE":
		default:
			v.fail("forward_config", p+".http.method", "unsupported HTTP method %q", t.HTTP.Method)
		}
		if t.HTTP.TimeoutMS < 0 {
			v.fail("forward_config", p+".http.timeout_ms", "timeout cannot be negative")
		}
	case "tcp_custom":
		v.customProtocol(t.TCPCustom, p+".tcp_custom", false)
	case "udp_custom":
		v.customProtocol(t.UDPCustom, p+".udp_custom", true)
	}
}

func (v *validator) customProtocol(protocol *CustomProtocol, path string, udp bool) {
	if protocol == nil {
		v.fail("forward_config", path, "target requires custom protocol settings")
		return
	}
	if strings.TrimSpace(protocol.Host) == "" {
		v.fail("forward_config", path+".host", "host is required")
	}
	if protocol.Port < 1 || protocol.Port > 65535 {
		v.fail("forward_config", path+".port", "port must be in 1..65535")
	}
	if protocol.AckTimeoutMS < 0 {
		v.fail("forward_config", path+".ack_timeout_ms", "timeout cannot be negative")
	}
	switch protocol.AckMode {
	case "none":
	case "match":
		if protocol.AckHex == "" && protocol.AckRegex == "" && protocol.AckLength <= 0 {
			v.fail("forward_config", path+".ack_mode", "match mode requires ack_hex, ack_regex or ack_length")
		}
	default:
		v.fail("forward_config", path+".ack_mode", "ack_mode must be match or none")
	}
	if protocol.AckHex != "" {
		if _, err := hex.DecodeString(protocol.AckHex); err != nil {
			v.fail("forward_config", path+".ack_hex", "ack_hex must be valid hexadecimal")
		}
	}
	if protocol.AckRegex != "" {
		if _, err := regexp.Compile(protocol.AckRegex); err != nil {
			v.fail("forward_config", path+".ack_regex", "invalid regular expression: %v", err)
		}
	}
	if protocol.AckLength < 0 {
		v.fail("forward_config", path+".ack_length", "ack length cannot be negative")
	}
	if udp && protocol.AckLength > 1400 {
		v.fail("forward_config", path+".ack_length", "UDP datagrams cannot exceed 1400 bytes")
	}
}

func (v *validator) quotas(system System, targets []ForwardTarget) {
	if system.HistoryMaxMB < 16 {
		v.fail("quota_minimum", "system.history_max_mb", "history quota must be at least 16 MiB")
	}
	if system.ForwardQueueMaxMB < 8 {
		v.fail("quota_minimum", "system.forward_queue_max_mb", "forward queue quota must be at least 8 MiB")
	}
	var total, size, maxBytes big.Int
	for i, t := range targets {
		if t.Queue.MaxBytes < 0 {
			v.fail("quota_minimum", item("forward_targets", i)+".queue.max_bytes", "queue size cannot be negative")
		} else {
			total.Add(&total, size.SetInt64(t.Queue.MaxBytes))
		}
	}
	maxBytes.Lsh(maxBytes.SetInt64(system.ForwardQueueMaxMB), 20)
	if system.ForwardQueueMaxMB >= 8 && total.Cmp(&maxBytes) > 0 {
		v.issues = append(v.issues, Issue{
			Code: "quota_exceeded", Path: "forward_targets", Severity: "warning",
			Message: "total target queue bytes exceed system.forward_queue_max_mb",
		})
	}
}

type virtualKey struct{ device, point string }

type virtualNode struct {
	path         string
	dependencies []virtualKey
}

func (v *validator) virtualGraph(templates []DeviceTemplate, devices []DeviceInstance) {
	nodes := make(map[virtualKey]virtualNode)
	var order []virtualKey
	add := func(t *DeviceTemplate, templatePath, device string) {
		for i, p := range t.VirtualPoints {
			key := virtualKey{device, p.ID}
			node := virtualNode{path: item(templatePath+".virtual_points", i) + ".depends_on"}
			for _, ref := range p.DependsOn {
				target, point, global := strings.Cut(ref, ".")
				if !global {
					target, point = device, ref
				}
				node.dependencies = append(node.dependencies, virtualKey{target, point})
			}
			if _, exists := nodes[key]; !exists {
				order = append(order, key)
				nodes[key] = node
			}
		}
	}
	used := make(map[*DeviceTemplate]bool)
	for _, d := range devices {
		if idx := v.devices[d.ID]; idx != nil {
			add(idx.template, idx.path, d.ID)
			used[idx.template] = true
		}
	}
	for i := range templates {
		t := &templates[i]
		if !used[t] {
			path := item("templates", i)
			add(t, path, path)
		}
	}

	incoming := make(map[virtualKey]int)
	dependents := make(map[virtualKey][]virtualKey)
	var ready []virtualKey
	for _, key := range order {
		for _, dependency := range nodes[key].dependencies {
			if _, isVirtual := nodes[dependency]; isVirtual {
				incoming[key]++
				dependents[dependency] = append(dependents[dependency], key)
			}
		}
		if incoming[key] == 0 {
			ready = append(ready, key)
		}
	}
	for next := 0; next < len(ready); next++ {
		for _, dependent := range dependents[ready[next]] {
			incoming[dependent]--
			if incoming[dependent] == 0 {
				ready = append(ready, dependent)
			}
		}
	}
	reported := make(map[string]bool)
	for _, key := range order {
		path := nodes[key].path
		if incoming[key] > 0 && !reported[path] {
			v.fail("virtual_cycle", path, "dependencies of virtual point %q contain a cycle", key.point)
			reported[path] = true
		}
	}
}

type mappedInterval struct {
	start, end int
	path       string
}

type statusSlot struct {
	address int
	path    string
}

func (v *validator) slave(slave ModbusSlave) {
	if slave.Enabled && (slave.UnitID < 1 || slave.UnitID > 247) {
		v.fail("slave_id_range", "modbus_slave.unit_id", "unit ID must be in 1..247")
	}
	if slave.Enabled && strings.TrimSpace(slave.ListenAddr) == "" {
		v.fail("slave_config", "modbus_slave.listen_addr", "listen address is required when enabled")
	}
	if base := slave.StatusBaseAddress; base != nil && (*base < 0 || *base >= addressSpace) {
		v.fail("address_range", "modbus_slave.status_base_address", "status base address must be in 0..65535")
	}
	ids := make(map[string]bool)
	spaces := make(map[string][]mappedInterval)
	var statuses []statusSlot
	var automatic []string
	occupied := make(map[int]bool)
	for i, m := range slave.Mappings {
		p := item("modbus_slave.mappings", i)
		v.id(m.ID, p+".id", ids)
		validSpace := true
		switch m.RegisterType {
		case "coil", "discrete", "holding", "input":
		default:
			v.fail("register_type", p+".register_type", "unknown register type %q", m.RegisterType)
			validSpace = false
		}
		width := registerWidth(m.DataType, m.ByteLen)
		if width == 0 || ((m.RegisterType == "coil" || m.RegisterType == "discrete") && m.DataType != "bool") {
			v.fail("invalid_data_type", p+".data_type", "invalid data type %q or width for this space", m.DataType)
		}
		v.byteOrder(m.ByteOrder, p+".byte_order")
		if m.Address < 0 || m.Address >= addressSpace || width > addressSpace-m.Address {
			v.fail("address_range", p+".address", "mapping interval exceeds the 16-bit address space")
		} else if width > 0 && validSpace {
			spaces[m.RegisterType] = append(spaces[m.RegisterType], mappedInterval{m.Address, m.Address + width, p + ".address"})
		}
		v.mapping(m, p)
		if addr := m.QualityRegister; addr != nil {
			field := p + ".quality_register"
			if *addr < 0 || *addr >= addressSpace {
				v.fail("address_range", field, "quality register must be in 0..65535")
			} else {
				spaces["input"] = append(spaces["input"], mappedInterval{*addr, *addr + 1, field})
				occupied[*addr] = true
			}
		}
		if binding := m.ControlBinding; binding != nil {
			field := p + ".control_binding.status_register"
			if addr := binding.StatusRegister; addr != nil {
				if *addr < 0 || *addr >= addressSpace {
					v.fail("address_range", field, "status register must be in 0..65535")
				} else {
					statuses = append(statuses, statusSlot{*addr, field})
					occupied[*addr] = true
				}
			} else if m.Access == "wo" || m.Access == "rw" {
				automatic = append(automatic, field)
			}
		}
	}

	if base := slave.StatusBaseAddress; base != nil && *base >= 0 && *base < addressSpace {
		next := *base
		for _, path := range automatic {
			for occupied[next] {
				next++
			}
			if next == addressSpace {
				v.fail("address_range", path, "no address available for implicit status register")
				continue
			}
			statuses = append(statuses, statusSlot{next, path})
			next++
		}
	}
	slices.SortStableFunc(statuses, func(a, b statusSlot) int { return a.address - b.address })
	for _, space := range []string{"coil", "discrete", "holding", "input"} {
		intervals := spaces[space]
		slices.SortStableFunc(intervals, func(a, b mappedInterval) int { return a.start - b.start })
		var furthest mappedInterval
		for _, r := range intervals {
			if r.start < furthest.end {
				v.fail("mapping_overlap", r.path, "overlaps %s in %s space", furthest.path, space)
			}
			if r.end > furthest.end {
				furthest = r
			}
			if space == "holding" || space == "input" {
				first, _ := slices.BinarySearchFunc(statuses, r.start, func(s statusSlot, start int) int { return s.address - start })
				for j := first; j < len(statuses) && statuses[j].address < r.end; j++ {
					slot := statuses[j]
					v.fail("status_overlap", slot.path, "status address %d overlaps %s in %s space", slot.address, r.path, space)
				}
			}
		}
	}
}

func (v *validator) mapping(m SlaveMapping, path string) {
	write := m.Access == "wo" || m.Access == "rw"
	switch m.Access {
	case "ro", "wo", "rw":
	default:
		v.fail("invalid_access", path+".access", "access must be ro, wo or rw")
	}
	if write && (m.RegisterType == "input" || m.RegisterType == "discrete") {
		v.fail("invalid_access", path+".access", "%s space is read-only", m.RegisterType)
	}
	if m.Access == "ro" || m.Access == "rw" || m.SourcePoint != "" || m.QualityRegister != nil {
		v.pointRef(m.SourcePoint, path+".source_point", nil)
	}

	p := path + ".control_binding"
	if m.ControlBinding == nil {
		if write {
			v.fail("write_binding", p, "writable mapping requires a control binding")
		}
		return
	}
	if !write {
		v.fail("invalid_access", p, "only writable mappings can bind a control")
	}
	b := m.ControlBinding
	tpl := v.devices[b.DeviceID]
	if tpl == nil {
		v.fail("missing_reference", p+".device_id", "unknown device %q", b.DeviceID)
		return
	}
	ctrl := v.controlRef(tpl, b.DeviceID, b.ControlTemplateID, p+".control_template_id")
	if ctrl == nil {
		return
	}
	if param := controlParam(ctrl, b.ParamName); param == nil {
		v.fail("missing_reference", p+".param_name", "unknown control parameter %q", b.ParamName)
	} else if param.Type != m.DataType {
		v.fail("write_binding", p+".param_name", "mapping data type %q differs from parameter type %q", m.DataType, param.Type)
	}
	for _, param := range ctrl.Params {
		if param.Required && param.Name != b.ParamName {
			v.fail("write_binding", p+".param_name", "binding cannot supply required parameter %q", param.Name)
		}
	}
}
