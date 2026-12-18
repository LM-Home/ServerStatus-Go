//go:build !windows

package collector

import "github.com/shirou/gopsutil/v3/mem"

func systemSwapMemory() (total, used uint64) {
	if swap, err := mem.SwapMemory(); err == nil {
		return swap.Total, swap.Used
	}
	return 0, 0
}
