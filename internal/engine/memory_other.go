//go:build !unix

package engine

import "errors"

// processRSS has no implementation on this OS (Windows: none, not
// tested). An engine with a memory limit is stopped there, with a message
// that names the setting that runs it without one.
func processRSS(pid int) (int64, error) {
	return 0, errors.New("not implemented on this OS")
}

func memWrap(name string, args []string, limit int64) (string, []string) { return name, args }

func physicalMemory() int64 { return 0 }
