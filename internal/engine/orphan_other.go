//go:build !unix

package engine

import "errors"

// No guard and no record on this OS (Windows: none, not tested): an
// engine can outlive a node that is killed there.
func startGuard(pid int) (release func(), err error) { return func() {}, nil }

func procIdent(pid int) (start, command string, err error) {
	return "", "", errors.New("not implemented on this OS")
}

func killProcess(pid int) error { return errors.New("not implemented on this OS") }
