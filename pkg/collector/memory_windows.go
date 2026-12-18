package collector

import (
	"os"
	"runtime"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	enumPageFilesW      = windows.NewLazySystemDLL("psapi.dll").NewProc("EnumPageFilesW")
	pageFileCallbackPtr = windows.NewCallback(collectPageFile)
)

// ENUM_PAGE_FILE_INFORMATION uses pointer-sized SIZE_T fields on both ABIs.
type pageFileInformation struct {
	size, reserved                  uint32
	totalSize, totalInUse, peakUsed uintptr
}

type pageFileUsage struct {
	total, used uint64
}

func collectPageFile(usage *pageFileUsage, info *pageFileInformation, _ *uint16) uintptr {
	pageSize := uint64(os.Getpagesize())
	usage.total += uint64(info.totalSize) * pageSize
	usage.used += uint64(info.totalInUse) * pageSize
	return 1
}

func systemSwapMemory() (total, used uint64) {
	// Windows commit limits include RAM; enumerate the actual page files instead.
	var usage pageFileUsage
	result, _, _ := enumPageFilesW.Call(pageFileCallbackPtr, uintptr(unsafe.Pointer(&usage)))
	runtime.KeepAlive(&usage)
	if result == 0 {
		return 0, 0
	}
	return usage.total, usage.used
}
