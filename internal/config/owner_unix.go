//go:build unix

package config

import (
	"os"
	"syscall"
)

// unixModes says that a file's mode bits and owner decide who may use it.
const unixModes = true

// ownedByMe reports whether a file belongs to the user the node runs as.
func ownedByMe(fi os.FileInfo) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && int(st.Uid) == os.Geteuid()
}

// ownedByRoot reports whether a file belongs to the administrator.
func ownedByRoot(fi os.FileInfo) bool {
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && st.Uid == 0
}
