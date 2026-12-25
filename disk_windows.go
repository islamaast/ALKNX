//go:build windows

package main

import (
	"syscall"
	"unsafe"
)

func diskUsage(path string) (diskUsageInfo, error) {
	root := path + "\\"
	var free, total, avail uint64
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	getDiskFreeSpaceEx := kernel32.NewProc("GetDiskFreeSpaceExW")
	r, _, err := getDiskFreeSpaceEx.Call(
		(uint64)(unsafe.Pointer(syscall.StringToUTF16Ptr(root))),
		(uint64)(unsafe.Pointer(&free)),
		(uint64)(unsafe.Pointer(&total)),
		(uint64)(unsafe.Pointer(&avail)),
	)
	if r == 0 {
		return diskUsageInfo{}, err
	}
	return diskUsageInfo{Free: free, Total: total}, nil
}
