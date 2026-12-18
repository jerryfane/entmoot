package main

import "syscall"

// onTmpfs reports whether dir is on tmpfs, whose writes never reach a disk
// and so never show in /proc/self/io write_bytes.
func onTmpfs(dir string) bool {
	const tmpfsMagic = 0x01021994
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return false
	}
	return st.Type == tmpfsMagic
}
