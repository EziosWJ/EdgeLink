package api

import (
	"math"
	"net/http"
	"net/url"
	"strconv"

	"github.com/EziosWJ/EdgeLink/internal/storage"
)

func (q *queries) history(w http.ResponseWriter, r *http.Request) {
	query, limit, cursor, ok := queryPage(w, r)
	if !ok {
		return
	}
	if cursor > math.MaxInt64 {
		invalidQuery(w, "cursor", "cursor is out of range")
		return
	}
	startMS, ok := queryMillis(w, query, "start_ms")
	if !ok {
		return
	}
	endMS, ok := queryMillis(w, query, "end_ms")
	if !ok {
		return
	}
	if startMS > 0 && endMS > 0 && startMS > endMS {
		invalidQuery(w, "start_ms", "start_ms must not be after end_ms")
		return
	}
	page, err := q.storage.QueryHistory(r.Context(), storage.HistoryQuery{
		DeviceID: query.Get("device_id"), PointID: query.Get("point_id"),
		StartMS: startMS, EndMS: endMS, Limit: limit, Cursor: int64(cursor),
	})
	if err != nil {
		writeStorageQueryError(w)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (q *queries) faults(w http.ResponseWriter, r *http.Request) {
	query, limit, cursor, ok := queryPage(w, r)
	if !ok {
		return
	}
	if cursor > math.MaxInt64 {
		invalidQuery(w, "cursor", "cursor is out of range")
		return
	}
	unresolved := false
	if raw := query.Get("unresolved_only"); raw != "" {
		value, err := strconv.ParseBool(raw)
		if err != nil || len(query["unresolved_only"]) != 1 {
			invalidQuery(w, "unresolved_only", "must be a boolean")
			return
		}
		unresolved = value
	}
	page, err := q.storage.QueryFaults(r.Context(), storage.FaultQuery{
		EntityType: query.Get("entity_type"), EntityID: query.Get("entity_id"),
		UnresolvedOnly: unresolved, Limit: limit, Cursor: int64(cursor),
	})
	if err != nil {
		writeStorageQueryError(w)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func queryMillis(w http.ResponseWriter, query url.Values, name string) (int64, bool) {
	raw, present := query[name]
	if !present {
		return 0, true
	}
	value, err := strconv.ParseInt(raw[0], 10, 64)
	if len(raw) != 1 || err != nil || value < 0 {
		invalidQuery(w, name, "must be a nonnegative Unix millisecond timestamp")
		return 0, false
	}
	return value, true
}

func writeStorageQueryError(w http.ResponseWriter) {
	writeError(w, http.StatusServiceUnavailable, "STORAGE_UNAVAILABLE", "storage query unavailable")
}
