//go:build !linux

package worker

func checkFreeSpace(string) error { return nil }
