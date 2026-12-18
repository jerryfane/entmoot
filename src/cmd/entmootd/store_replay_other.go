//go:build !linux

package main

// onTmpfs is only needed where write_bytes comes from /proc/self/io.
func onTmpfs(string) bool { return false }
