package app

import (
	"fmt"
	"strings"

	"github.com/EziosWJ/EdgeLink/internal/api"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/forward"
	"github.com/EziosWJ/EdgeLink/internal/opcua"
	"github.com/EziosWJ/EdgeLink/internal/slave"
)

var allServices = config.Plan{ModbusSlaveChanged: true, ModbusRTUSlaveChanged: true, OPCUAServerChanged: true}

func (r *Runtime) stopServices(p config.Plan) {
	if p.ModbusSlaveChanged {
		r.stopSlave()
	}
	if p.ModbusRTUSlaveChanged && r.RTU != nil {
		r.RTU.Close()
		r.RTU = nil
	}
	if p.OPCUAServerChanged && r.UA != nil {
		r.UA.Close()
		r.UA = nil
	}
}
func (r *Runtime) startServices(b *config.Bundle, p config.Plan) error {
	var failures []error
	if p.ModbusSlaveChanged {
		if err := r.startSlave(b); err != nil {
			failures = append(failures, fmt.Errorf("modbus_slave.listen_addr: %w", err))
		}
	}
	if p.ModbusRTUSlaveChanged && b.ModbusRTUSlave.Enabled {
		s, err := slave.StartRTU(slave.Options{Bundle: b, Store: r.Store, Logger: r.logger})
		if err != nil {
			failures = append(failures, fmt.Errorf("modbus_rtu_slave.port: %w", err))
		} else {
			r.RTU = s
		}
	}
	if p.OPCUAServerChanged && b.OPCUAServer.Enabled {
		s, err := opcua.Start(b.OPCUAServer, r.Store)
		if err != nil {
			failures = append(failures, err)
		} else {
			r.UA = s
		}
	}
	if len(failures) == 0 {
		return nil
	}
	view := api.ValidationView{}
	for _, err := range failures {
		path, msg, ok := strings.Cut(err.Error(), ": ")
		if !ok {
			path = "opcua_server"
			msg = "service initialization failed"
		}
		view.Errors = append(view.Errors, config.Issue{Path: path, Code: "service_start", Message: msg, Severity: "error"})
	}
	return fmt.Errorf("%s: %s: %w", view.Errors[0].Path, view.Errors[0].Message, &api.ValidationError{View: view})
}

type targetStatus struct {
	ID         string `json:"id"`
	State      string `json:"state"`
	QueueDepth *int64 `json:"queue_depth"`
	LastError  string `json:"last_error"`
}
type forwardingStatus struct {
	Services []slave.Status `json:"services"`
	Targets  []targetStatus `json:"targets"`
}

func (r *Runtime) ForwardingStatus() any {
	r.applyMu.Lock()
	defer r.applyMu.Unlock()
	b := r.CurrentBundle()
	absent := func(id string, enabled bool) slave.Status {
		s := slave.Status{ID: id, State: "disabled"}
		if enabled {
			s.State = "error"
			s.LastError = "service unavailable"
		}
		return s
	}
	services := []slave.Status{absent("modbus_slave", b.ModbusSlave.Enabled), absent("modbus_rtu_slave", b.ModbusRTUSlave.Enabled), absent("opcua_server", b.OPCUAServer.Enabled)}
	if r.Slave != nil {
		services[0] = r.Slave.Status()
	}
	if r.RTU != nil {
		services[1] = r.RTU.Status()
	}
	if r.UA != nil {
		services[2] = r.UA.Status()
	}
	stats := map[string]forward.TargetStats{}
	if r.Forward != nil {
		for _, s := range r.Forward.Stats().Targets {
			stats[s.TargetID] = s
		}
	}
	targets := make([]targetStatus, 0, len(b.ForwardTargets))
	for _, t := range b.ForwardTargets {
		v := targetStatus{ID: t.ID, State: "unknown"}
		if !t.Enabled {
			v.State = "disabled"
		} else if s, ok := stats[t.ID]; ok {
			if !s.BacklogUnavailable {
				v.QueueDepth = &s.Backlog
			}
			if s.Connected {
				v.State = "connected"
			}
			if s.LastError != "" {
				v.State = "error"
				v.LastError = s.LastError
			}
		}
		targets = append(targets, v)
	}
	return forwardingStatus{services, targets}
}
