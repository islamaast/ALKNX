//go:build !windows

package main

import "syscall"

func diskUsage(path string) (diskUsageInfo, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return diskUsageInfo{}, err
	}
	return diskUsageInfo{
		Free:  st.Bfree * uint64(st.Bsize),
		Total: st.Blocks * uint64(st.Bsize),
	}, nil
}
