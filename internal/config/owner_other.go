//go:build !unix

package config

import "os"

// unixModes is false here: the mode bits that Go reports on this system
// do not say who may use a file, and a file's owner is not read. The
// checks of PrivateDir and Load that need them are not made.
const unixModes = false

func ownedByMe(os.FileInfo) bool   { return true }
func ownedByRoot(os.FileInfo) bool { return true }
