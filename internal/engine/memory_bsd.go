//go:build unix && !linux && !darwin

package engine

// memWrap: no limit is set in the process itself on this OS (not tested).
func memWrap(name string, args []string, limit int64) (string, []string) { return name, args }
