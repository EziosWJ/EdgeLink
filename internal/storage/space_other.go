//go:build !linux

package storage

import "errors"

func defaultDiskStat(string) (DiskSpace, error) {
	return DiskSpace{}, errors.New("disk space monitoring is implemented for Linux only")
}
