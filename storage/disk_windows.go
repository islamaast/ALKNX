//go:build windows
package storage

import (
	"syscall"
	"unsafe"
)

type syscallStat struct {
	Total uint64
	Free  uint64
}

func statDisk(path string, st *syscallStat) error {
	root := path
	if len(root) >= 2 {
		root = root[:2] + "\\"
	}
	var free, total, avail uint64
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	proc := kernel32.NewProc("GetDiskFreeSpaceExW")
	r, _, err := proc.Call(
		0,
		0,
		0,
		0,
	)
	_ = r
	_ = err
	_ = unsafe.Sizeof(0)
	// fallback: use syscall directly
	return syscall.GetDiskFreeSpaceEx(syscall.StringToUTF16Ptr(root), &free, &total, &avail)
}
