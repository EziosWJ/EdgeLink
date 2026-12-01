package api

import (
	"net/http"
	"runtime"
	"strconv"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/diagnostics"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
)

type healthResponse struct {
	Status          string `json:"status"`
	Version         string `json:"version"`
	ActiveRevision  int64  `json:"active_revision"`
	UptimeSec       int64  `json:"uptime_sec"`
	StorageDegraded bool   `json:"storage_degraded"`
}

func (q *queries) health(w http.ResponseWriter, _ *http.Request) {
	bundle := q.currentBundle()
	status := "ok"
	for _, channel := range bundle.Channels {
		if metrics, active := q.scheduler.ChannelStats(channel.ID); active && !metrics.Connected {
			status = "degraded"
			break
		}
	}
	if status == "ok" {
		for _, device := range bundle.Devices {
			if health, active := q.scheduler.DeviceHealth(device.ID); active && health.State != scheduler.Online {
				status = "degraded"
				break
			}
		}
	}
	degraded := q.storage != nil && q.storage.Degraded()
	if degraded {
		status = "degraded"
	}
	writeJSON(w, http.StatusOK, healthResponse{
		Status: status, Version: q.version, ActiveRevision: bundle.Revision,
		UptimeSec: int64(time.Since(q.startedAt) / time.Second), StorageDegraded: degraded,
	})
}

type metricsResponse struct {
	RSSMB             *float64         `json:"rss_mb"`
	Goroutines        int              `json:"goroutines"`
	DiskFreeMB        *float64         `json:"disk_free_mb"`
	DroppedRuleEvents uint64           `json:"dropped_rule_events"`
	ForwardBacklog    uint64           `json:"forward_backlog"`
	ForwardEvicted    uint64           `json:"forward_evicted_total"`
	StorageDegraded   bool             `json:"storage_degraded"`
	HistoryWritten    uint64           `json:"history_written_total"`
	HistoryDropped    uint64           `json:"history_dropped_total"`
	Channels          []channelMetrics `json:"channels"`
}

type channelMetrics struct {
	ChannelID             string  `json:"channel_id"`
	Connected             bool    `json:"connected"`
	QueueDepth            int     `json:"queue_depth"`
	DroppedSubmissions    uint64  `json:"dropped_submissions"`
	Transactions          uint64  `json:"transactions"`
	Retries               uint64  `json:"retries"`
	TransactionsPerSecond float64 `json:"transactions_per_sec"`
	RecentAttempts        int     `json:"recent_attempts"`
	Timeouts              int     `json:"timeouts"`
	TimeoutRate           float64 `json:"timeout_rate"`
	CRCErrors             int     `json:"crc_errors"`
	CRCErrorRate          float64 `json:"crc_error_rate"`
}

func (q *queries) metrics(w http.ResponseWriter, _ *http.Request) {
	bundle := q.currentBundle()
	rss, diskFree := hostMetrics()
	result := metricsResponse{
		RSSMB: rss, Goroutines: runtime.NumGoroutine(), DiskFreeMB: diskFree,
		DroppedRuleEvents: q.bus.Metrics().DroppedRuleEvents,
		Channels:          make([]channelMetrics, 0, len(bundle.Channels)),
	}
	if q.forward != nil {
		result.ForwardBacklog = uint64(max(q.forward.Backlog(), 0))
		result.ForwardEvicted = q.forward.Evicted()
	}
	if q.storage != nil {
		stats := q.storage.Stats()
		result.StorageDegraded = stats.Degraded
		result.HistoryWritten = stats.HistoryWritten
		result.HistoryDropped = stats.HistoryDropped
	}
	uptime := max(time.Since(q.startedAt).Seconds(), 1)
	for _, channel := range bundle.Channels {
		current, active := q.scheduler.ChannelStats(channel.ID)
		if !active {
			continue
		}
		recent := q.diagnostics.ChannelStats(channel.ID)
		metrics := channelMetrics{
			ChannelID: channel.ID, Connected: current.Connected, QueueDepth: current.QueueDepth,
			DroppedSubmissions: current.Dropped, Transactions: current.Transactions, Retries: current.Retries,
			TransactionsPerSecond: float64(current.Transactions) / uptime,
			RecentAttempts:        recent.Attempts, Timeouts: recent.Timeouts, CRCErrors: recent.CRCErrors,
		}
		if recent.Attempts != 0 {
			metrics.TimeoutRate = float64(recent.Timeouts) / float64(recent.Attempts)
			metrics.CRCErrorRate = float64(recent.CRCErrors) / float64(recent.Attempts)
		}
		result.Channels = append(result.Channels, metrics)
	}
	writeJSON(w, http.StatusOK, result)
}

type pointResponse struct {
	point.PointValue
	Value            any     `json:"value"`
	ValueStr         *string `json:"value_str"`
	RawValueStr      *string `json:"raw_value_str"`
	LastGoodValueStr *string `json:"last_good_value_str"`
}

func pointDTO(value point.PointValue) pointResponse {
	return pointResponse{
		PointValue: value, Value: value.EngValue, ValueStr: valueString(value.EngValue),
		RawValueStr: valueString(value.RawValue), LastGoodValueStr: valueString(value.LastGoodValue),
	}
}

func (q *queries) points(w http.ResponseWriter, r *http.Request) {
	query, limit, cursor, ok := queryPage(w, r)
	if !ok {
		return
	}
	deviceID, quality := query.Get("device_id"), point.Quality(query.Get("quality"))
	switch quality {
	case "", point.QualityInit, point.QualityGood, point.QualityBadComm, point.QualityInvalid, point.QualityStale, point.QualityPaused:
	default:
		invalidQuery(w, "quality", "unknown point quality")
		return
	}
	result := indexedPage(q.store.Snapshot(), limit, cursor, func(value point.PointValue) (pointResponse, bool) {
		if (deviceID != "" && deviceID != value.DeviceID) || (quality != "" && quality != value.Quality) {
			return pointResponse{}, false
		}
		return pointDTO(value), true
	})
	writeJSON(w, http.StatusOK, result)
}

func (q *queries) point(w http.ResponseWriter, r *http.Request) {
	value, ok := q.store.Get(r.PathValue("device_id"), r.PathValue("point_id"))
	if !ok {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "point not found")
		return
	}
	writeJSON(w, http.StatusOK, pointDTO(value))
}

type statusItem struct {
	EntityType          string     `json:"entity_type"`
	ChannelID           string     `json:"channel_id"`
	DeviceID            string     `json:"device_id,omitempty"`
	Status              string     `json:"status"`
	Online              bool       `json:"online"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
	LastSuccessAt       *time.Time `json:"last_success_at"`
}

func (q *queries) deviceStatus(w http.ResponseWriter, r *http.Request) {
	_, limit, cursor, ok := queryPage(w, r)
	if !ok {
		return
	}
	bundle := q.currentBundle()
	items := make([]statusItem, 0, len(bundle.Channels)+len(bundle.Devices))
	connected := make(map[string]bool, len(bundle.Channels))
	for _, channel := range bundle.Channels {
		metrics, active := q.scheduler.ChannelStats(channel.ID)
		connected[channel.ID] = metrics.Connected
		item := statusItem{
			EntityType: "channel", ChannelID: channel.ID, Status: "disabled", Online: metrics.Connected,
			ConsecutiveFailures: metrics.ConsecutiveFailures,
		}
		if !metrics.LastSuccessAt.IsZero() {
			item.LastSuccessAt = &metrics.LastSuccessAt
		}
		if active {
			item.Status = string(scheduler.Offline)
			if metrics.Connected {
				item.Status = string(scheduler.Online)
			}
		}
		items = append(items, item)
	}
	for _, device := range bundle.Devices {
		item := statusItem{
			EntityType: "device", ChannelID: device.ChannelID, DeviceID: device.ID, Status: "disabled",
		}
		if health, active := q.scheduler.DeviceHealth(device.ID); active {
			item.Status = string(health.State)
			item.ConsecutiveFailures = health.ConsecutiveFailures
			if !health.LastSuccessAt.IsZero() {
				item.LastSuccessAt = &health.LastSuccessAt
			}
			if !connected[device.ChannelID] {
				item.Status = string(scheduler.Offline)
			}
			item.Online = item.Status == string(scheduler.Online) || item.Status == string(scheduler.Degraded)
		}
		items = append(items, item)
	}
	start := int(min(cursor, uint64(len(items))))
	end := start + min(limit, len(items)-start)
	result := page[statusItem]{Items: items[start:end], HasMore: end < len(items)}
	if result.HasMore {
		result.NextCursor = strconv.Itoa(end)
	}
	writeJSON(w, http.StatusOK, result)
}

func (q *queries) frames(w http.ResponseWriter, r *http.Request) {
	query, limit, cursor, ok := queryPage(w, r)
	if !ok {
		return
	}
	filter := diagnostics.Filter{
		ChannelID: query.Get("channel_id"), DeviceID: query.Get("device_id"), Result: diagnostics.Result(query.Get("result")),
	}
	switch filter.Result {
	case "", diagnostics.ResultOK, diagnostics.ResultTimeout, diagnostics.ResultCRCError, diagnostics.ResultException, diagnostics.ResultIOError:
	default:
		invalidQuery(w, "result", "unknown diagnostic result")
		return
	}
	frames := q.diagnostics.Query(filter)
	result := page[diagnostics.Frame]{Items: make([]diagnostics.Frame, 0, min(limit, len(frames)))}
	for i := len(frames) - 1; i >= 0; i-- {
		frame := frames[i]
		if cursor != 0 && frame.Seq >= cursor {
			continue
		}
		if len(result.Items) == limit {
			result.NextCursor = strconv.FormatUint(result.Items[limit-1].Seq, 10)
			result.HasMore = true
			break
		}
		result.Items = append(result.Items, frame)
	}
	writeJSON(w, http.StatusOK, result)
}
