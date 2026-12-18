package collector

import (
	"context"
	"syscall"
	"unsafe"

	gnet "github.com/shirou/gopsutil/v3/net"
	"golang.org/x/sys/windows"
)

func nonLinuxCounts(ctx context.Context) (tcp, udp, processes, threads int) {
	if ctx.Err() != nil {
		return
	}
	connections, _ := gnet.ConnectionsWithContext(ctx, "inet")
	for _, conn := range connections {
		switch conn.Type {
		case syscall.SOCK_STREAM:
			tcp++
		case syscall.SOCK_DGRAM:
			udp++
		}
	}
	if ctx.Err() != nil {
		return
	}
	// One snapshot contains every process's thread count; querying each PID
	// separately would repeatedly enumerate the entire process table.
	snapshot, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPPROCESS, 0)
	if err != nil {
		return
	}
	defer windows.CloseHandle(snapshot)
	var entry windows.ProcessEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	for err = windows.Process32First(snapshot, &entry); err == nil && ctx.Err() == nil; err = windows.Process32Next(snapshot, &entry) {
		processes++
		threads += int(entry.Threads)
	}
	return
}
