//go:build !windows
package storage

import "syscall"

type syscallStat struct {
	Total uint64
	Free  uint64
}

func statDisk(path string, st *syscallStat) error {
	var buf syscall.Statfs_t
	if err := syscall.Statfs(path, &buf); err != nil {
		return err
	}
	st.Total = buf.Blocks * uint64(buf.Bsize)
	st.Free = buf.Bfree * uint64(buf.Bsize)
	return nil
}
