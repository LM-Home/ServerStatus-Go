package collector

import (
	"context"
	"os/exec"
	"time"
)

func nonLinuxCounts(ctx context.Context) (tcp, udp, processes, threads int) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	// These commands are part of the base system; gopsutil's connection
	// enumeration on FreeBSD requires the optional lsof package.
	if output, err := exec.CommandContext(ctx, "netstat", "-an").Output(); err == nil {
		tcp, udp = parseBSDNetstat(output)
	}
	// Read PID and thread counts in one snapshot, avoiding per-PID races.
	if output, err := exec.CommandContext(ctx, "ps", "-axo", "pid=,nlwp=").Output(); err == nil {
		processes, threads = parseBSDProcesses(output)
	}
	return
}
