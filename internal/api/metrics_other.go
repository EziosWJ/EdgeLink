//go:build !linux

package api

func hostMetrics() (rssMB, diskFreeMB *float64) {
	return nil, nil
}
