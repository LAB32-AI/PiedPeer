//go:build unix

package engine

import (
	"errors"
	"os"
	"syscall"
)

const unixModes = true

func lstatFacts(path string) (fileFacts, error) {
	fi, err := os.Lstat(path)
	if err != nil {
		return fileFacts{}, err
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok {
		return fileFacts{}, errors.New("no owner is known")
	}
	f := fileFacts{uid: int(st.Uid), gid: int(st.Gid), mode: fi.Mode()}
	if fi.Mode()&os.ModeSymlink != 0 {
		if f.link, err = os.Readlink(path); err != nil {
			return fileFacts{}, err
		}
	}
	return f, nil
}
