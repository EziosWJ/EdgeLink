//go:build linux

package storage

import (
	"fmt"
	"syscall"
)

// defaultDiskStat uses statfs(2), which is available on every Linux target
// including armv7 without CGO.
func defaultDiskStat(path string) (DiskSpace, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return DiskSpace{}, fmt.Errorf("statfs: %w", err)
	}
	return DiskSpace{
		FreeBytes:  uint64(stat.Bavail) * uint64(stat.Bsize),
		TotalBytes: uint64(stat.Blocks) * uint64(stat.Bsize),
	}, nil
}
