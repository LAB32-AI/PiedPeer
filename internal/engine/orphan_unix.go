//go:build unix

package engine

import (
	"os/exec"
	"strconv"
	"syscall"
)

// guardScript waits for a line from the node. "q": the engine has ended
// and the node is alive, nothing to do. The end of the pipe without it:
// the node is gone, and the engine ($0, its PID) is killed. The signals a
// terminal sends to everything started from it are ignored, so that this
// process is there until the node is gone. Only what every sh has built
// in is used.
const guardScript = `trap '' INT TERM HUP; read x; [ "$x" = q ] || kill -9 "$0"`

// startGuard starts the process that kills the engine process pid when
// this node is gone. release tells it that the engine has ended; it is
// called once, after the engine process was waited for. Between that and
// the node's death there is no moment in which the PID can belong to
// another program, short of the node being killed in the microseconds
// between the two and the system handing the same PID out again at once.
func startGuard(pid int) (release func(), err error) {
	g := exec.Command("/bin/sh", "-c", guardScript, strconv.Itoa(pid))
	w, err := g.StdinPipe() // close-on-exec: no other child of the node holds it
	if err != nil {
		return nil, err
	}
	if err := g.Start(); err != nil {
		w.Close()
		return nil, err
	}
	go func() { _ = g.Wait() }()
	return func() {
		_, _ = w.Write([]byte("q\n"))
		_ = w.Close()
	}, nil
}

func killProcess(pid int) error { return syscall.Kill(pid, syscall.SIGKILL) }
