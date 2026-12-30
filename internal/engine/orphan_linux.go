package engine

import (
	"os"
	"strconv"
	"strings"
)

// procIdent is when a process began and its command line, from
// /proc/<pid>/stat and /proc/<pid>/cmdline. Compiled for Linux, not run
// on a Linux machine (statStart is tested on its own).
func procIdent(pid int) (start, command string, err error) {
	dir := "/proc/" + strconv.Itoa(pid)
	stat, err := os.ReadFile(dir + "/stat")
	if err != nil {
		return "", "", err
	}
	if start, err = statStart(string(stat)); err != nil {
		return "", "", err
	}
	cmdline, err := os.ReadFile(dir + "/cmdline")
	if err != nil {
		return "", "", err
	}
	return start, strings.TrimSpace(strings.ReplaceAll(string(cmdline), "\x00", " ")), nil
}
