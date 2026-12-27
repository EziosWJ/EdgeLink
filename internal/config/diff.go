package config

import (
	"reflect"
	"sort"
)

// ChangeSet lists the entity IDs added, updated and removed between two
// bundles. Every slice is sorted by ID.
type ChangeSet struct {
	Added   []string `json:"added"`
	Updated []string `json:"updated"`
	Removed []string `json:"removed"`
}

// Plan is the change summary used to drive a partial hot update. Channels and
// Devices describe structural changes by ID, ForwardTargets describes target
// changes, and the booleans report order-sensitive changes to rules, scripts
// and the Modbus slave map. AffectedChannels lists the existing channels whose
// worker must be restarted because the channel itself or a device on it
// changed.
type Plan struct {
	Channels              ChangeSet `json:"channels"`
	ForwardTargets        ChangeSet `json:"forward_targets"`
	RulesChanged          bool      `json:"rules_changed"`
	ScriptsChanged        bool      `json:"scripts_changed"`
	ModbusRTUSlaveChanged bool      `json:"modbus_rtu_slave_changed"`
	OPCUAServerChanged    bool      `json:"opcua_server_changed"`
	ModbusSlaveChanged    bool      `json:"modbus_slave_changed"`
	Devices               ChangeSet `json:"devices"`
	AffectedChannels      []string  `json:"affected_channels"`
}

type templateRef struct{ id, version string }

// Diff compares the running bundle with a candidate bundle. A device is
// considered updated when its instance or overrides change, or when the
// template it resolves to (matched by template ID and version) changes, so a
// template edit propagates to every device using it. A nil bundle is treated
// as an empty bundle, and Diff(nil, nil) returns the zero Plan.
func Diff(oldBundle, newBundle *Bundle) Plan {
	var empty Bundle
	if oldBundle == nil {
		oldBundle = &empty
	}
	if newBundle == nil {
		newBundle = &empty
	}

	sharedMapChanged := !reflect.DeepEqual(oldBundle.ModbusSlave.Mappings, newBundle.ModbusSlave.Mappings) ||
		!reflect.DeepEqual(oldBundle.ModbusSlave.StatusBaseAddress, newBundle.ModbusSlave.StatusBaseAddress)
	uaSourcesChanged := newBundle.OPCUAServer.Enabled && (!reflect.DeepEqual(oldBundle.Templates, newBundle.Templates) ||
		!reflect.DeepEqual(oldBundle.Devices, newBundle.Devices))
	plan := Plan{
		RulesChanged:          !reflect.DeepEqual(oldBundle.Rules, newBundle.Rules),
		ScriptsChanged:        !reflect.DeepEqual(oldBundle.Scripts, newBundle.Scripts),
		ModbusRTUSlaveChanged: oldBundle.ModbusRTUSlave != newBundle.ModbusRTUSlave || (newBundle.ModbusRTUSlave.Enabled && sharedMapChanged),
		OPCUAServerChanged:    !reflect.DeepEqual(oldBundle.OPCUAServer, newBundle.OPCUAServer) || uaSourcesChanged,
		ModbusSlaveChanged:    !reflect.DeepEqual(oldBundle.ModbusSlave, newBundle.ModbusSlave),
	}

	oldChannels := channelIndex(oldBundle.Channels)
	newChannels := channelIndex(newBundle.Channels)
	plan.Channels = diffByID(oldChannels, newChannels, func(a, b Channel) bool {
		return reflect.DeepEqual(a, b)
	})

	oldTargets := forwardTargetIndex(oldBundle.ForwardTargets)
	newTargets := forwardTargetIndex(newBundle.ForwardTargets)
	plan.ForwardTargets = diffByID(oldTargets, newTargets, func(a, b ForwardTarget) bool {
		return reflect.DeepEqual(a, b)
	})

	oldTemplates := deviceTemplateIndex(oldBundle.Templates)
	newTemplates := deviceTemplateIndex(newBundle.Templates)
	oldDevices := deviceIndex(oldBundle.Devices)
	newDevices := deviceIndex(newBundle.Devices)
	oldRules, oldScripts := deviceAutomation(oldBundle, oldTemplates)
	newRules, newScripts := deviceAutomation(newBundle, newTemplates)
	plan.RulesChanged = plan.RulesChanged || !reflect.DeepEqual(oldRules, newRules)
	plan.ScriptsChanged = plan.ScriptsChanged || !reflect.DeepEqual(oldScripts, newScripts)
	plan.Devices = diffByID(oldDevices, newDevices, func(oldDevice, newDevice DeviceInstance) bool {
		if !reflect.DeepEqual(oldDevice, newDevice) {
			return false
		}
		oldTemplate := oldTemplates[templateRef{oldDevice.TemplateID, oldDevice.TemplateVersion}]
		newTemplate := newTemplates[templateRef{newDevice.TemplateID, newDevice.TemplateVersion}]
		return reflect.DeepEqual(oldTemplate, newTemplate)
	})

	// A channel is affected when its own definition changed or when a device
	// on it was added, removed or updated. A device moving between channels
	// affects both the old and the new channel; templates used by no device
	// never affect a channel restart.
	affected := make(map[string]struct{})
	for _, id := range plan.Channels.Updated {
		addAffected(affected, id)
	}
	for _, id := range plan.Devices.Added {
		addAffected(affected, newDevices[id].ChannelID)
	}
	for _, id := range plan.Devices.Removed {
		addAffected(affected, oldDevices[id].ChannelID)
	}
	for _, id := range plan.Devices.Updated {
		a, b := oldDevices[id], newDevices[id]
		if a.PackageVersion != "" && b.PackageVersion != "" {
			x, y := oldTemplates[templateRef{a.TemplateID, a.TemplateVersion}], newTemplates[templateRef{b.TemplateID, b.TemplateVersion}]
			a.PackageVersion, a.TemplateVersion, a.StateRenames, a.StateVersion = "", "", nil, 0
			b.PackageVersion, b.TemplateVersion, b.StateRenames, b.StateVersion = "", "", nil, 0
			if x != nil && y != nil && reflect.DeepEqual(a, b) && reflect.DeepEqual(x.Tasks, y.Tasks) && reflect.DeepEqual(x.Points, y.Points) && reflect.DeepEqual(x.VirtualPoints, y.VirtualPoints) {
				continue
			}
		}
		addAffected(affected, oldDevices[id].ChannelID)
		addAffected(affected, newDevices[id].ChannelID)
	}
	if len(affected) != 0 {
		plan.AffectedChannels = make([]string, 0, len(affected))
		for id := range affected {
			plan.AffectedChannels = append(plan.AffectedChannels, id)
		}
		sort.Strings(plan.AffectedChannels)
	}
	return plan
}

type deviceScripts struct {
	version string
	scripts []Script
	tasks   []string
}

func deviceAutomation(bundle *Bundle, templates map[templateRef]*DeviceTemplate) (map[string][]Rule, map[string]deviceScripts) {
	rules := make(map[string][]Rule)
	scripts := make(map[string]deviceScripts)
	channels := channelIndex(bundle.Channels)
	for _, device := range bundle.Devices {
		if !device.Enabled || !channels[device.ChannelID].Enabled {
			continue
		}
		template := templates[templateRef{device.TemplateID, device.TemplateVersion}]
		if template == nil {
			continue
		}
		if len(template.Rules) > 0 {
			rules[device.ID] = template.Rules
		}
		automation := deviceScripts{version: device.PackageVersion, scripts: template.Scripts}
		for _, task := range template.Tasks {
			if task.Mode == "conditional" {
				automation.tasks = append(automation.tasks, task.ID)
			}
		}
		if len(automation.scripts) > 0 || len(automation.tasks) > 0 {
			scripts[device.ID] = automation
		}
	}
	return rules, scripts
}

// diffByID compares two ID-indexed collections and returns sorted ID lists.
func diffByID[T any](oldItems, newItems map[string]T, equal func(T, T) bool) ChangeSet {
	var changes ChangeSet
	if len(oldItems) == 0 && len(newItems) == 0 {
		return changes
	}
	ids := make([]string, 0, len(oldItems)+len(newItems))
	for id := range oldItems {
		ids = append(ids, id)
	}
	for id := range newItems {
		if _, exists := oldItems[id]; !exists {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		oldItem, hasOld := oldItems[id]
		newItem, hasNew := newItems[id]
		switch {
		case !hasOld:
			changes.Added = append(changes.Added, id)
		case !hasNew:
			changes.Removed = append(changes.Removed, id)
		case !equal(oldItem, newItem):
			changes.Updated = append(changes.Updated, id)
		}
	}
	return changes
}

func channelIndex(channels []Channel) map[string]Channel {
	index := make(map[string]Channel, len(channels))
	for _, channel := range channels {
		index[channel.ID] = channel
	}
	return index
}

func forwardTargetIndex(targets []ForwardTarget) map[string]ForwardTarget {
	index := make(map[string]ForwardTarget, len(targets))
	for _, target := range targets {
		index[target.ID] = target
	}
	return index
}

func deviceIndex(devices []DeviceInstance) map[string]DeviceInstance {
	index := make(map[string]DeviceInstance, len(devices))
	for _, device := range devices {
		index[device.ID] = device
	}
	return index
}

func deviceTemplateIndex(templates []DeviceTemplate) map[templateRef]*DeviceTemplate {
	index := make(map[templateRef]*DeviceTemplate, len(templates))
	for i := range templates {
		template := &templates[i]
		index[templateRef{template.ID, template.Version}] = template
	}
	return index
}

func addAffected(affected map[string]struct{}, channelID string) {
	if channelID != "" {
		affected[channelID] = struct{}{}
	}
}
