package scheduler

import (
	"time"

	"github.com/EziosWJ/EdgeLink/internal/modbus"
)

type HealthState string

const (
	Online   HealthState = "online"
	Degraded HealthState = "degraded"
	Offline  HealthState = "offline"
	Probing  HealthState = "probing"
)

type DeviceHealth struct {
	State               HealthState
	ConsecutiveFailures int
	LastSuccessAt       time.Time
}

type deviceState struct {
	id        string
	health    DeviceHealth
	nextProbe time.Time
	tasks     []*taskState
}

func (d *deviceState) available() bool {
	return d.health.State == Online || d.health.State == Degraded
}

func (d *deviceState) record(result modbus.TransactionResult, now time.Time, timing Timing) {
	if result.Err == nil {
		// A valid exception still proves communication with the device.
		d.health.State = Online
		d.health.ConsecutiveFailures = 0
		if result.Response.ExceptionCode == 0 {
			d.health.LastSuccessAt = now
		}
		d.nextProbe = time.Time{}
		return
	}
	// A failed manual or control transaction on an offline device leaves
	// the scheduled heartbeat in place.
	if d.health.State == Offline {
		return
	}
	if d.health.ConsecutiveFailures < timing.OfflineFailThreshold {
		d.health.ConsecutiveFailures++
	}
	if !d.available() || d.health.ConsecutiveFailures >= timing.OfflineFailThreshold {
		d.health.State = Offline
		d.nextProbe = now.Add(timing.OfflineProbeInterval)
		return
	}
	d.health.State = Degraded
}
