package collector

import (
	"context"
	"fmt"
	"os"

	"github.com/shirou/gopsutil/v3/disk"
	"golang.org/x/sys/unix"
)

func readDiskCounters(ctx context.Context) (map[string]disk.IOCountersStat, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stats, err := os.ReadFile("/proc/diskstats")
	if err != nil {
		return nil, err
	}
	return linuxDiskCounters("/sys/block", stats)
}

func diskUsageAt(path string) (string, *disk.UsageStat, error) {
	var st unix.Stat_t
	if err := unix.Stat(path, &st); err != nil {
		return "", nil, err
	}
	dev := uint64(st.Dev)
	usage, err := disk.Usage(path)
	return fmt.Sprintf("%d:%d", unix.Major(dev), unix.Minor(dev)), usage, err
}

func (c *Collector) getDisk() (total, used uint64, incomplete bool) {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		total, used, _ = localDiskUsage()
		return total, used, true
	}
	local := parseMountInfo(data)
	self, selfErr := os.Stat("/proc/self/ns/mnt")
	init, initErr := os.Stat("/proc/1/ns/mnt")
	if selfErr == nil && initErr == nil && os.SameFile(self, init) {
		return mountUsage(local, nil, false, diskUsageAt)
	}
	// Containers may hide namespace symlinks but still expose PID 1's mounts.
	host, err := os.ReadFile("/proc/1/mountinfo")
	if err != nil {
		total, used, _ = mountUsage(local, nil, false, diskUsageAt)
		return total, used, true
	}
	return mountUsage(parseMountInfo(host), local, true, diskUsageAt)
}
