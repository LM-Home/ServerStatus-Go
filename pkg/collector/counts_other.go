//go:build !windows && !freebsd

package collector

import "context"

func nonLinuxCounts(context.Context) (tcp, udp, processes, threads int) {
	return
}
