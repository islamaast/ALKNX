//go:build windows
package storage

import "syscall"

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
	err := syscall.GetDiskFreeSpaceEx(syscall.StringToUTF16Ptr(root), &free, &total, &avail)
	if err != nil {
		return err
	}
	st.Free = free
	st.Total = total
	return nil
}
