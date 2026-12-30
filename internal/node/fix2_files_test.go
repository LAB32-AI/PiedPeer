package node

import (
	"bufio"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/LAB32-AI/PiedPeer/internal/config"
	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// Finding R2-FILES-2, the honest side: a member that takes a piece slowly
// keeps its slot while nobody else needs it; when another member finds no
// slot, the slow one loses its slot, is told to wait, and then gets the
// rest of the piece from the byte it reached. Nothing of the piece is sent
// twice.
func TestSlowUploadLosesItsSlotAndContinues(t *testing.T) {
	a := newNode(t, "alice", 0, func(c *config.Config, o *Options) { c.Weights.UploadSlots = 1 })
	id := importModel(t, a, "big", 9<<20, false) // three pieces
	b := newNode(t, "bob", 0)
	c := newNode(t, "carol", 0)
	join(t, a, b)
	join(t, a, c)
	m, _, err := a.loadManifest(manifest.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	whole, err := a.Weights.ReadPiece(m, manifest.ID(id), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256(whole)
	ask := func(n *testNode, piece, offset uint32) (*bufio.Reader, *pb.WeightsResponse) {
		s, r := reviewP2PWeights(t, n, a, &pb.WeightsRequest{ModelId: id, GroupId: a.groupID(), Offset: offset,
			What: &pb.WeightsRequest_Piece{Piece: piece}})
		_ = s.SetDeadline(time.Now().Add(2 * time.Minute))
		var resp pb.WeightsResponse
		if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &resp); err != nil {
			t.Fatalf("piece %d offset %d: no answer: %v", piece, offset, err)
		}
		return r, &resp
	}
	// Bob takes piece 0 at about 20 kB/s.
	r, resp := ask(b, 0, 0)
	if resp.Error != 0 || resp.PieceLen != manifest.PieceSize {
		t.Fatalf("bob's piece: %s, %d bytes", resp.Error, resp.PieceLen)
	}
	got := make([]byte, 0, manifest.PieceSize)
	began := time.Now()
	buf := make([]byte, 32<<10)
	var cutAfter time.Duration
	asked := false
	for {
		n, err := io.ReadFull(r, buf)
		got = append(got, buf[:n]...)
		if err != nil {
			cutAfter = time.Since(began)
			break
		}
		if len(got) == manifest.PieceSize {
			t.Fatal("bob got the whole piece; the test does not test what it is for")
		}
		// While nobody else asks, bob keeps the slot, far beyond the time
		// after which it can be taken. Then carol asks.
		if !asked && time.Since(began) > slowUploadTestWait {
			asked = true
			if cr, resp := ask(c, 2, 0); resp.Error != 0 {
				t.Fatalf("carol, with the only slot held by a slow upload, is answered %s", resp.Error)
			} else if _, err := io.CopyN(io.Discard, cr, int64(resp.PieceLen)); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(1500 * time.Millisecond)
	}
	if !asked || len(got) == 0 {
		t.Fatalf("bob's upload was cut after %s with %d bytes, before another member asked", cutAfter, len(got))
	}
	t.Logf("bob had %d kB after %s when his slot went to carol", len(got)>>10, cutAfter.Round(time.Second))
	// Bob is told to wait, and then gets the rest.
	if _, resp := ask(b, 0, uint32(len(got))); resp.Error != pb.ErrorCode_BUSY || resp.RetryMs == 0 {
		t.Fatalf("right after losing the slot bob is answered %s, wait %d ms", resp.Error, resp.RetryMs)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		r, resp := ask(b, 0, uint32(len(got)))
		if resp.Error == pb.ErrorCode_BUSY && time.Now().Before(deadline) {
			time.Sleep(time.Duration(resp.RetryMs) * time.Millisecond)
			continue
		}
		if resp.Error != 0 || int(resp.PieceLen) != manifest.PieceSize-len(got) {
			t.Fatalf("the rest of the piece from byte %d: %s, %d bytes", len(got), resp.Error, resp.PieceLen)
		}
		rest := make([]byte, resp.PieceLen)
		if _, err := io.ReadFull(r, rest); err != nil {
			t.Fatal(err)
		}
		got = append(got, rest...)
		break
	}
	if sha256.Sum256(got) != want {
		t.Fatal("the start and the rest together are not the piece")
	}
}

// slowUploadTestWait: longer than the time after which the slot of a slow
// upload can be taken (p2p.slowWindow, 15 s).
const slowUploadTestWait = 25 * time.Second

// fix2FilesAsk sends one piece request on a new stream and reads the answer.
func fix2FilesAsk(t *testing.T, from, to *testNode, id string, piece, offset uint32) (func(), *bufio.Reader, *pb.WeightsResponse) {
	t.Helper()
	s, r := reviewP2PWeights(t, from, to, &pb.WeightsRequest{ModelId: id, GroupId: to.groupID(), Offset: offset,
		What: &pb.WeightsRequest_Piece{Piece: piece}})
	_ = s.SetDeadline(time.Now().Add(2 * time.Minute))
	var resp pb.WeightsResponse
	if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &resp); err != nil {
		t.Errorf("piece %d offset %d: no answer: %v", piece, offset, err)
		resp.Error = pb.ErrorCode_INTERNAL
	}
	return func() { _ = s.Reset() }, r, &resp
}

// Four members with two streams each read about 20 kB/s, end every stream
// themselves after 14 s - before the 15 s after which a slow upload can
// lose its slot - and ask again at once, for as long as the test runs (about 45 s). A member that wants
// a piece gets a slot within 25 s of its first request (15 s, the first
// seconds of the next stream, and its own pause between requests), and
// within 10 s later on, when the four are made to wait.
func TestSlowMembersThatStartAgainDoNotKeepTheSlots(t *testing.T) {
	a := newNode(t, "alice", 0)
	id := importModel(t, a, "big", 9<<20, false) // three pieces
	var slow []*testNode
	for _, name := range []string{"m1", "m2", "m3", "m4"} {
		m := newNode(t, name, 0)
		join(t, a, m)
		slow = append(slow, m)
	}
	c := newNode(t, "carol", 0)
	join(t, a, c)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	pause := func(d time.Duration) bool {
		select {
		case <-stop:
			return false
		case <-time.After(d):
			return true
		}
	}
	for _, m := range slow {
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(m *testNode, piece uint32) {
				defer wg.Done()
				buf := make([]byte, 32<<10)
				for {
					reset, r, resp := fix2FilesAsk(t, m, a, id, piece, 0)
					if resp.Error != 0 {
						reset()
						if !pause(max(time.Duration(resp.RetryMs)*time.Millisecond, 200*time.Millisecond)) {
							return
						}
						continue
					}
					for began := time.Now(); time.Since(began) < 14*time.Second; {
						if _, err := io.ReadFull(r, buf); err != nil {
							break
						}
						if !pause(1600 * time.Millisecond) {
							reset()
							return
						}
					}
					reset()
				}
			}(m, uint32(i))
		}
	}
	defer wg.Wait()
	defer close(stop)
	// How long carol asks until she is sent a piece.
	wait := func() time.Duration {
		began := time.Now()
		for {
			reset, r, resp := fix2FilesAsk(t, c, a, id, 2, 0)
			if resp.Error == 0 {
				if _, err := io.CopyN(io.Discard, r, int64(resp.PieceLen)); err != nil {
					t.Fatal(err)
				}
				return time.Since(began)
			}
			reset()
			if resp.Error != pb.ErrorCode_BUSY || time.Since(began) > time.Minute {
				t.Fatalf("carol is answered %s after %s", resp.Error, time.Since(began).Round(time.Second))
			}
			time.Sleep(max(time.Duration(resp.RetryMs)*time.Millisecond, 500*time.Millisecond))
		}
	}
	time.Sleep(time.Second)
	first := wait()
	time.Sleep(time.Until(time.Now().Add(35*time.Second - first)))
	second := wait()
	time.Sleep(10 * time.Second)
	third := wait()
	t.Logf("carol waited %s for her first piece, %s for one 35 s later, %s for one after that",
		first.Round(100*time.Millisecond), second.Round(100*time.Millisecond), third.Round(100*time.Millisecond))
	if first > 25*time.Second || second > 10*time.Second || third > 10*time.Second {
		t.Errorf("four members that read slowly and start again every 14 s kept a member waiting %s, %s and %s (bounds: 25 s, 10 s, 10 s)", first, second, third)
	}
}

// One connection that breaks in the middle of a piece costs an honest
// member nothing: it is sent the rest at once, from the byte it reached.
func TestOneBrokenUploadIsNotPunished(t *testing.T) {
	a := newNode(t, "alice", 0)
	id := importModel(t, a, "big", 9<<20, false)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	m, _, err := a.loadManifest(manifest.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	whole, err := a.Weights.ReadPiece(m, manifest.ID(id), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256(whole)
	reset, r, resp := fix2FilesAsk(t, b, a, id, 0, 0)
	if resp.Error != 0 {
		t.Fatal(resp.Error)
	}
	got := make([]byte, 1<<20, manifest.PieceSize)
	if _, err := io.ReadFull(r, got); err != nil {
		t.Fatal(err)
	}
	reset() // the connection breaks
	time.Sleep(300 * time.Millisecond)
	_, r, resp = fix2FilesAsk(t, b, a, id, 0, uint32(len(got)))
	if resp.Error != 0 || int(resp.PieceLen) != manifest.PieceSize-len(got) {
		t.Fatalf("after one broken upload the rest of the piece is answered %s (wait %d ms), %d bytes", resp.Error, resp.RetryMs, resp.PieceLen)
	}
	rest := make([]byte, resp.PieceLen)
	if _, err := io.ReadFull(r, rest); err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(append(got, rest...)) != want {
		t.Fatal("the start and the rest together are not the piece")
	}
}

// Finding R2-FILES-1: when the 16 places for a model's signatures are held
// by signers that are in none of this node's groups (a database from
// before signatures were stored at the end only), the signature of a
// member of the group takes the place of one of them.
func TestMembersSignatureReplacesAStrangers(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	id := importModel(t, a, "tiny", 64<<10, false)
	rev2FilesJunkSigs(t, b, id, maxModelSigs)
	if err := b.Pull(ctxT(t), id, nil); err != nil {
		t.Fatal(err)
	}
	kept, err := b.Store.Signatures(id)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, s := range kept {
		found = found || s.Signer == a.ID.ID.String()
	}
	if !found || len(kept) != maxModelSigs {
		t.Fatalf("bob keeps %d signatures; alice's among them: %v", len(kept), found)
	}
}

// A downloaded model is deleted when its file was read and is not the
// model its manifest describes - not when the file could not be read at
// that moment. Before, any error of the reader, also a passing one of the
// disk, cost the whole download.
func TestDownloadIsKeptWhenTheFileCannotBeReadForTheCheck(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	id := importModel(t, a, "tiny", 64<<10, false)
	m, _, err := a.loadManifest(manifest.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	file := b.Weights.FilePath(manifest.ID(id), m.Files[0].Path)
	// The file cannot be opened from the moment it is complete.
	err = b.Node.Pull(ctxT(t), id, "", func(p PullProgress) {
		if p.DoneBytes == p.TotalBytes {
			_ = os.Chmod(file, 0)
		}
	})
	if err == nil {
		t.Fatal("the download succeeded although the file could not be read for the check")
	}
	if !errors.Is(err, errModelFileNotRead) {
		t.Fatalf("the error does not say that the file could not be read: %v", err)
	}
	if _, serr := os.Stat(file); serr != nil {
		t.Fatalf("the downloaded file is gone after %q: %v", err, serr)
	}
	if rec, rerr := b.Store.GetModel(id); rerr != nil || rec.Complete {
		t.Fatalf("the model's record: %+v, %v (want: there, not complete)", rec, rerr)
	}
	// The file can be read again: the next try completes without a byte
	// from anybody.
	if err := os.Chmod(file, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := b.Pull(ctxT(t), id, nil); err != nil {
		t.Fatalf("the next try: %v", err)
	}
	if rec, err := b.Store.GetModel(id); err != nil || !rec.Complete {
		t.Fatalf("after the next try the model is not complete: %v", err)
	}
}
