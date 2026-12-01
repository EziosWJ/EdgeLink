package api

import (
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

func hostMetrics() (rssMB, diskFreeMB *float64) {
	if status, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(status), "\n") {
			if value, ok := strings.CutPrefix(line, "VmRSS:"); ok {
				fields := strings.Fields(value)
				if len(fields) == 2 && fields[1] == "kB" {
					if kb, err := strconv.ParseUint(fields[0], 10, 64); err == nil {
						mb := float64(kb) / 1024
						rssMB = &mb
					}
				}
				break
			}
		}
	}
	var disk unix.Statfs_t
	if err := unix.Statfs(".", &disk); err == nil {
		mb := float64(disk.Bavail) * float64(disk.Bsize) / (1 << 20)
		diskFreeMB = &mb
	}
	return rssMB, diskFreeMB
}
