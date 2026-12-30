package main

import "golang.org/x/sys/unix"

// The requests that read and set a terminal's mode; ttySetFlush also
// drops input that was not read.
const (
	ttyGet      = unix.TIOCGETA
	ttySet      = unix.TIOCSETA
	ttySetFlush = unix.TIOCSETAF
)
