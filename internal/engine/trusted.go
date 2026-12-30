package engine

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// fileFacts is what TrustedPath looks at for one name on the way.
type fileFacts struct {
	uid, gid int
	mode     os.FileMode
	link     string // where a link points, for a link
}

// TrustedPath says why a program at path must not be run for the account
// (a user ID): because somebody else could put another program in its
// place. nil: nobody can, and real is the file itself, every link
// followed: that path is the one to start, not the one that was given.
//
// The way to the file is gone step by step from the top folder. Every
// folder on the way, also the folder a link sits in and every folder the
// link leads through, and the file itself must belong to the account or
// to root, and nobody else may be able to write to it: not everyone, and
// no group but an administrators' group, whose members can become root
// anyway (group 0; on macOS also "admin", group 80, which owns Homebrew's
// folders). Who is in any other group is not looked up, so any other
// group that can write is refused. A link must itself belong to the
// account or to root. A folder with the sticky mode (/tmp) may be
// writable by all: an entry in it can be renamed or removed by its owner
// alone, and the entry's owner is checked. The message names the first
// folder or file that fails, and who can write.
//
// It is one look, not a lock: what is checked can still be changed
// between this look and the start by those who were allowed to write.
func TrustedPath(path string, account int) (real string, err error) {
	if !unixModes {
		return path, nil
	}
	return trustedPath(path, account, runtime.GOOS, lstatFacts)
}

const maxLinkHops = 40

func splitPath(p string) []string {
	var out []string
	for _, c := range strings.Split(p, "/") {
		if c != "" && c != "." {
			out = append(out, c)
		}
	}
	return out
}

func trustedPath(path string, account int, goos string, stat func(string) (fileFacts, error)) (string, error) {
	real, err := trustedWalk(path, account, goos, stat)
	if err != nil {
		return "", err
	}
	return real, nil
}

func trustedWalk(path string, account int, goos string, stat func(string) (fileFacts, error)) (string, error) {
	if !filepath.IsAbs(path) {
		return "", fmt.Errorf("%q is not a full path", path)
	}
	check := func(p string, f fileFacts) error {
		if f.uid != account && f.uid != 0 {
			return fmt.Errorf("%s belongs to another user of this computer (user %d), who could replace the program", p, f.uid)
		}
		perm := f.mode.Perm()
		if f.mode.IsDir() && f.mode&os.ModeSticky != 0 {
			// A folder like /tmp: everyone may add to it, but only the
			// owner of an entry may rename or remove that entry, and the
			// next step checks who owns the entry.
			return nil
		}
		if perm&0o002 != 0 {
			return fmt.Errorf("every user of this computer can write to %s (mode %o) and could replace the program; run \"chmod o-w\" on it", p, perm)
		}
		if perm&0o020 != 0 && f.gid != 0 && !(goos == "darwin" && f.gid == 80) {
			return fmt.Errorf("the members of group %d can write to %s (mode %o) and could replace the program (who is in that group is not looked up); run \"chmod g-w\" on it", f.gid, p, perm)
		}
		return nil
	}
	top, err := stat("/")
	if err != nil {
		return "", fmt.Errorf("/ could not be looked at: %w", err)
	}
	if err := check("/", top); err != nil {
		return "", err
	}
	cur, rest, hops := "/", splitPath(path), 0
	for len(rest) > 0 {
		name := rest[0]
		rest = rest[1:]
		if name == ".." {
			cur = filepath.Dir(cur) // a folder above: looked at on the way down
			continue
		}
		p := filepath.Join(cur, name)
		f, err := stat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return "", fmt.Errorf("%s is not there", p)
			}
			return "", fmt.Errorf("%s could not be looked at: %w", p, err)
		}
		if f.mode&os.ModeSymlink != 0 {
			// The folder the link sits in (cur) was checked. The link
			// itself must be the account's or root's: in a folder all may
			// add to (/tmp), anybody can make a link. Then the way it
			// points is gone the same way.
			if f.uid != account && f.uid != 0 {
				return "", fmt.Errorf("the link %s belongs to another user of this computer (user %d), who decides where it leads", p, f.uid)
			}
			if hops++; hops > maxLinkHops {
				return "", fmt.Errorf("%s: too many links one after the other", path)
			}
			if filepath.IsAbs(f.link) {
				cur = "/"
			}
			rest = append(splitPath(f.link), rest...)
			continue
		}
		if err := check(p, f); err != nil {
			return "", err
		}
		switch {
		case f.mode.IsDir():
			cur = p
		case len(rest) > 0:
			return "", fmt.Errorf("%s is not a folder", p)
		case !f.mode.IsRegular():
			return "", fmt.Errorf("%s is not a program file", p)
		default:
			return p, nil // the file itself, no link on the way
		}
	}
	return "", fmt.Errorf("%s is a folder, not a program", path)
}
