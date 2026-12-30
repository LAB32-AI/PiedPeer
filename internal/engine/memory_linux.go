package engine

import (
	"errors"
	"os"
	"strconv"
	"strings"
)

// processRSS is the resident memory of a process in bytes, from
// /proc/<pid>/statm (second field, in pages).
func processRSS(pid int) (int64, error) {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/statm")
	if err != nil {
		return 0, err
	}
	f := strings.Fields(string(b))
	if len(f) < 2 {
		return 0, errors.New("statm: not understood")
	}
	pages, err := strconv.ParseInt(f[1], 10, 64)
	if err != nil {
		return 0, err
	}
	return pages * int64(os.Getpagesize()), nil
}

// physicalMemory is the computer's memory in bytes ("MemTotal" of
// /proc/meminfo), or 0 if it cannot be read. Not tested on a Linux
// machine.
func physicalMemory() int64 {
	b, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if f := strings.Fields(line); len(f) >= 2 && f[0] == "MemTotal:" {
			kb, _ := strconv.ParseInt(f[1], 10, 64)
			return kb << 10
		}
	}
	return 0
}

// memWrap: no limit is set in the process itself on Linux (not tested: a
// limit on the address space is known to break GPU drivers that reserve
// large ranges). The limit is kept by measuring only.
func memWrap(name string, args []string, limit int64) (string, []string) { return name, args }
