//go:build !linux

package collector

import (
	"context"

	"github.com/shirou/gopsutil/v3/disk"
)

func readDiskCounters(ctx context.Context) (map[string]disk.IOCountersStat, error) {
	return disk.IOCountersWithContext(ctx)
}

func (c *Collector) getDisk() (total, used uint64, incomplete bool) {
	return localDiskUsage()
}
