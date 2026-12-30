//go:build unix && !linux

package engine

import (
	"errors"
	"os/exec"
	"strconv"
	"strings"
)

// procIdent is when a process began and its command line, as `ps` says
// them ("Tue Dec 29 15:41:06 2026", to the second). Tested on macOS only.
func procIdent(pid int) (start, command string, err error) {
	cmd := exec.Command("ps", "-ww", "-o", "lstart=", "-o", "command=", "-p", strconv.Itoa(pid))
	cmd.Env = []string{"LC_ALL=C", "PATH=/bin:/usr/bin"}
	out, err := cmd.Output()
	if err != nil {
		return "", "", err // ps ends with 1 when there is no such process
	}
	f := strings.Fields(string(out))
	if len(f) < 6 {
		return "", "", errors.New("ps: not understood")
	}
	return strings.Join(f[:5], " "), strings.Join(f[5:], " "), nil
}
