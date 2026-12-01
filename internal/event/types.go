// Package event distributes committed point updates to isolated subscribers.
package event

import (
	"time"

	"github.com/EziosWJ/EdgeLink/internal/point"
)

const (
	SnapshotCapacity = 512
	RuleCapacity     = 1024
)

// PointBatchEvent carries committed values. ChannelID, DeviceID and TaskID
// identify the originating acquisition when present. Values can also include
// virtual points on other devices. Each subscriber owns its Values slice.
type PointBatchEvent struct {
	ChannelID string             `json:"channel_id,omitempty"`
	DeviceID  string             `json:"device_id,omitempty"`
	TaskID    string             `json:"task_id,omitempty"`
	SampledAt time.Time          `json:"sampled_at"`
	Values    []point.PointValue `json:"values"`
	// ScriptOrigins records the script instances that led to this write.
	// Each subscriber owns its copy of the chain.
	ScriptOrigins []ScriptOrigin `json:"-"`
}

type ScriptOrigin struct {
	DeviceID string
	ScriptID string
}

type Metrics struct {
	// DroppedRuleEvents counts rejected deliveries across rule subscribers.
	DroppedRuleEvents uint64 `json:"dropped_rule_events"`
}
