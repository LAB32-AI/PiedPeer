//go:build darwin || linux

package main

import (
	"os"
	"os/signal"
	"syscall"

	"golang.org/x/sys/unix"
)

// ttyHidden says that this build can read a line at a terminal without
// showing it (hideInput).
const ttyHidden = true

// hideInput prepares the terminal f for reading a secret that is typed or
// pasted: what arrives is not shown, and it is handed over as it arrives,
// not line by line. The second matters as much as the first: in the
// terminal's line mode a line holds 1,023 characters on macOS, and what
// is pasted beyond them is dropped, the Enter key included.
//
// ok is false when f is not a terminal or its mode cannot be changed;
// nothing was changed then. Otherwise restore must be called: it puts the
// mode back and drops input that was not read, so that what is left of a
// paste does not go to the shell. Ctrl-C still ends the program; the mode
// is put back first.
func hideInput(f *os.File) (restore func(), ok bool) {
	fd := int(f.Fd())
	old, err := unix.IoctlGetTermios(fd, ttyGet)
	if err != nil {
		return nil, false
	}
	hidden := *old
	hidden.Lflag &^= unix.ECHO | unix.ECHONL | unix.ICANON
	hidden.Lflag |= unix.ISIG
	hidden.Iflag |= unix.ICRNL
	hidden.Cc[unix.VMIN], hidden.Cc[unix.VTIME] = 1, 0
	if unix.IoctlSetTermios(fd, ttySet, &hidden) != nil {
		return nil, false
	}
	back := func() { _ = unix.IoctlSetTermios(fd, ttySetFlush, old) }
	sig, done := make(chan os.Signal, 1), make(chan struct{})
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM, syscall.SIGHUP)
	go func() {
		select {
		case <-sig:
			back()
			os.Stderr.WriteString("\n")
			os.Exit(130)
		case <-done:
		}
	}()
	return func() {
		signal.Stop(sig)
		close(done)
		back()
	}, true
}
