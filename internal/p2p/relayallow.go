package p2p

import (
	"bufio"
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"

	"github.com/LAB32-AI/PiedPeer/internal/group"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// Who a relay serves is a list of the operator's: group IDs, and owners'
// peer IDs (every group of that owner). It has two sources that are merged:
// the config file ([relay] groups) and a file in the data directory that
// "relay allow" and "relay remove" write, one entry on a line. A running
// relay reads the file again every RelayAllowReread, so the operator
// changes the list without a restart and without a listener for commands.

const (
	// MaxRelayAllowed is how many entries a relay's list may have, the
	// config file and the list file together.
	MaxRelayAllowed = 256
	// RelayAllowReread is how often a running relay reads the list file.
	RelayAllowReread = 3 * time.Second
	// RelayAllowFile is the list file's name in the data directory.
	RelayAllowFile = "relay-allow.list"
	// A line is at most a group ID (128 bytes); the rest is room for
	// comment lines.
	maxRelayAllowBytes = 64 << 10
)

// CheckRelayEntry reports whether id can stand on a relay's list: an
// owner's peer ID or a group's ID, written the way the node shows it.
// owner says which of the two it is.
func CheckRelayEntry(id string) (owner bool, err error) {
	o, err := group.OwnerOf(id)
	if err != nil {
		return false, fmt.Errorf("%q is not a peer ID or a group ID", clip(id))
	}
	own, _, isGroup := strings.Cut(id, ".")
	// A peer ID has more than one spelling and a group's ID is made with
	// one of them: an entry in another spelling would match no group.
	if o.String() != own {
		return false, fmt.Errorf("%q is not written the way the node shows it (the same peer ID is %s there)", clip(id), o)
	}
	return !isGroup, nil
}

// clip shortens what somebody typed for an error message.
func clip(s string) string {
	if len(s) > 140 {
		return s[:140] + "..."
	}
	return s
}

// relayAllowSet checks the entries of both sources and merges them.
func relayAllowSet(lists ...[]string) (map[string]bool, error) {
	set := map[string]bool{}
	for _, l := range lists {
		for _, id := range l {
			if _, err := CheckRelayEntry(id); err != nil {
				return nil, fmt.Errorf("relay: %w", err)
			}
			set[id] = true
		}
	}
	if len(set) > MaxRelayAllowed {
		return nil, fmt.Errorf("relay: %d groups and owners are listed, and a relay lists at most %d", len(set), MaxRelayAllowed)
	}
	return set, nil
}

// ReadRelayAllow reads the list file: one entry on a line; empty lines and
// lines that begin with # are skipped. A file that is not there is an
// empty list. Every entry is checked, and a file with an entry that is
// not an ID, or with more than MaxRelayAllowed entries, is refused whole.
func ReadRelayAllow(path string) ([]string, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("relay: %w", err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxRelayAllowBytes+1))
	if err != nil {
		return nil, fmt.Errorf("relay: %w", err)
	}
	if len(raw) > maxRelayAllowBytes {
		return nil, fmt.Errorf("relay: %s is larger than %d KiB", path, maxRelayAllowBytes>>10)
	}
	var out []string
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if _, err := CheckRelayEntry(line); err != nil {
			return nil, fmt.Errorf("relay: %s, line %d: %w", path, n, err)
		}
		if slices.Contains(out, line) {
			continue
		}
		if len(out) >= MaxRelayAllowed {
			return nil, fmt.Errorf("relay: %s has more than %d entries", path, MaxRelayAllowed)
		}
		out = append(out, line)
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("relay: %s: %w", path, err)
	}
	return out, nil
}

// WriteRelayAllow replaces the list file, readable by its owner only. The
// entries are checked first; nothing is written when one is wrong.
func WriteRelayAllow(path string, ids []string) error {
	if _, err := relayAllowSet(ids); err != nil {
		return err
	}
	var b strings.Builder
	b.WriteString("# Groups and owners this relay serves, one ID on a line.\n" +
		"# Changed by \"relay allow\" and \"relay remove\"; a running relay reads it every few seconds.\n")
	for _, id := range ids {
		b.WriteString(id + "\n")
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	// A file left over from before keeps the mode it had.
	err = f.Chmod(0o600)
	if err == nil {
		_, err = f.WriteString(b.String())
	}
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if d, err := os.Open(filepath.Dir(path)); err == nil {
		_ = d.Sync()
		d.Close()
	}
	return nil
}

// Allowed returns the relay's list as it is now, sorted.
func (r *RelayServer) Allowed() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.allowed))
	for id := range r.allowed {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

// served returns the peers that are on a current member list. Caller holds r.mu.
func (r *RelayServer) served() map[string]bool {
	out := map[string]bool{}
	now := r.now()
	for _, ml := range r.lists {
		if group.MemberListCurrent(ml, now) != nil {
			continue
		}
		for _, m := range ml.MemberIds {
			out[m] = true
		}
	}
	return out
}

// SetAllowed replaces the relay's list. The member list of a group that is
// no longer on it is forgotten, and the peers that were served only
// because of such a group are disconnected: that ends their slot and every
// relayed connection from or to them. They may connect again and are then
// refused like anybody on no list.
//
// The highest version seen of such a group is kept for as long as it
// would have been kept anyway (raiseFloor), also in the state file: when
// the group is put back on the list, a list older than the one the relay
// last held is still refused, so a member that the owner removed does not
// come back with an old list.
func (r *RelayServer) SetAllowed(ids []string) error {
	allowed, err := relayAllowSet(ids)
	if err != nil {
		return err
	}
	r.mu.Lock()
	before := r.served()
	r.allowed = allowed
	dropped := 0
	for id := range r.lists {
		if !r.servesGroup(id) {
			delete(r.lists, id)
			delete(r.signed, id)
			r.dirty = true
			dropped++
		}
	}
	r.dropExpired()
	r.trimUnlistedFloors()
	r.saveIfDirty()
	after := r.served()
	r.mu.Unlock()
	closed := 0
	for id := range before {
		if after[id] {
			continue
		}
		p, err := peer.Decode(id)
		if err != nil || len(r.H.Network().ConnsToPeer(p)) == 0 {
			continue
		}
		_ = r.H.Network().ClosePeer(p)
		closed++
	}
	r.log.Info("the relay's list of groups and owners changed", "entries", len(allowed), "groups_no_longer_served", dropped, "peers_disconnected", closed)
	return nil
}

// maxUnlistedFloors is how many versions the relay remembers of groups
// that are not on its list (any more). Each is some 100 bytes and ends by
// itself after at most MemberListMaxValid and the life of a list; only the
// operator's own removals make them.
const maxUnlistedFloors = 16384

// trimUnlistedFloors keeps the versions remembered for groups off the
// list within maxUnlistedFloors: those that would end soonest go first.
// Caller holds r.mu.
func (r *RelayServer) trimUnlistedFloors() {
	var off []*pb.RelayFloor
	for id, f := range r.floors {
		if !r.servesGroup(id) {
			off = append(off, f)
		}
	}
	if len(off) <= maxUnlistedFloors {
		return
	}
	slices.SortFunc(off, func(a, b *pb.RelayFloor) int { return cmp.Compare(a.UntilUnix, b.UntilUnix) })
	for _, f := range off[:len(off)-maxUnlistedFloors] {
		delete(r.floors, f.GroupId)
		r.dirty = true
	}
}

// Reload reads the list file now and applies it when it changed. A file
// that cannot be read, or holds something that is not an ID, changes
// nothing: the relay goes on with the list it has.
func (r *RelayServer) Reload() error {
	if r.opts.AllowPath == "" {
		return nil
	}
	inFile, err := ReadRelayAllow(r.opts.AllowPath)
	if err != nil {
		return err
	}
	joined := strings.Join(inFile, "\n")
	r.mu.Lock()
	same := joined == r.inFile
	r.mu.Unlock()
	if same {
		return nil
	}
	if err := r.SetAllowed(append(slices.Clone(r.opts.Groups), inFile...)); err != nil {
		return err
	}
	r.mu.Lock()
	r.inFile = joined
	r.mu.Unlock()
	return nil
}

// watchAllow reads the list file every AllowEvery until the relay is closed.
func (r *RelayServer) watchAllow() {
	every := r.opts.AllowEvery
	if every <= 0 {
		every = RelayAllowReread
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	said := ""
	for {
		select {
		case <-r.done:
			return
		case <-tick.C:
		}
		err := r.Reload()
		// The same failure is said once, not every few seconds.
		if msg := fmt.Sprint(err); err != nil && msg != said {
			r.log.Error("could not read the relay's list of groups and owners; the relay goes on with the list it has", "err", err)
			said = msg
		} else if err == nil {
			said = ""
		}
	}
}
