//go:build unix && !linux

package engine

import (
	"os/exec"
	"strconv"
	"strings"
)

// processRSS is the resident memory of a process in bytes, as `ps` says
// it (kilobytes). Tested on macOS only.
func processRSS(pid int) (int64, error) {
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0, err
	}
	kb, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil {
		return 0, err
	}
	return kb << 10, nil
}

// physicalMemory is the computer's memory in bytes (`sysctl -n
// hw.memsize`), or 0 if it cannot be read. Tested on macOS only; a BSD
// that has no such name gives 0.
func physicalMemory() int64 {
	out, err := exec.Command("sysctl", "-n", "hw.memsize").Output()
	if err != nil {
		return 0
	}
	n, _ := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	return max(n, 0)
}
