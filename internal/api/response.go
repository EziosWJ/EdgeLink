package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
)

type errorResponse struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code    string        `json:"code"`
	Message string        `json:"message"`
	Details []errorDetail `json:"details"`
}

type errorDetail struct {
	Path    string `json:"path"`
	Message string `json:"message"`
}

func writeError(w http.ResponseWriter, status int, code, message string, details ...errorDetail) {
	if details == nil {
		details = []errorDetail{}
	}
	writeJSON(w, status, errorResponse{Error: errorBody{Code: code, Message: message, Details: details}})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	data, err := json.Marshal(value)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "could not encode response")
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

type page[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor"`
	HasMore    bool   `json:"has_more"`
}

func queryPage(w http.ResponseWriter, r *http.Request) (url.Values, int, uint64, bool) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		invalidQuery(w, "query", "malformed query string")
		return nil, 0, 0, false
	}
	limit := 100
	if raw, present := query["limit"]; present {
		limit, err = strconv.Atoi(raw[0])
		if len(raw) != 1 || err != nil || limit < 1 || limit > 1000 {
			invalidQuery(w, "limit", "must be an integer between 1 and 1000")
			return nil, 0, 0, false
		}
	}
	var cursor uint64
	if raw := query.Get("cursor"); raw != "" {
		cursor, err = strconv.ParseUint(raw, 10, 64)
	}
	if err != nil || len(query["cursor"]) > 1 {
		invalidQuery(w, "cursor", "must be an unsigned decimal integer")
		return nil, 0, 0, false
	}
	return query, limit, cursor, true
}

func invalidQuery(w http.ResponseWriter, field, message string) {
	writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid query parameter", errorDetail{Path: field, Message: message})
}

func indexedPage[S, T any](values []S, limit int, cursor uint64, selectItem func(S) (T, bool)) page[T] {
	result := page[T]{Items: make([]T, 0, min(limit, len(values)))}
	for i := min(cursor, uint64(len(values))); i < uint64(len(values)); i++ {
		item, include := selectItem(values[i])
		if !include {
			continue
		}
		if len(result.Items) == limit {
			result.NextCursor = strconv.FormatUint(i, 10)
			result.HasMore = true
			break
		}
		result.Items = append(result.Items, item)
	}
	return result
}

func valueString(value any) *string {
	if value == nil {
		return nil
	}
	text := fmt.Sprint(value)
	return &text
}
