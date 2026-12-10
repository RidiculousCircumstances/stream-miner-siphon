//go:build !linux && !darwin

package operator

func FreeBytes(path string) *uint64 { return nil }
