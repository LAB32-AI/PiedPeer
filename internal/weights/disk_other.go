//go:build !unix

package weights

// freeBytes is not implemented on this OS; -1 means unknown and skips the check.
func freeBytes(dir string) int64 { return -1 }
