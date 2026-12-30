package node

// Second security review (after the fixes), area FILES: manifests, GGUF,
// the transfer of model files, the model store, signatures.

import (
	"bufio"
	"crypto/rand"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/weights"
)

// rev2FilesJunkSigs stores n signatures of keys nobody knows for a model
// on a node. Each verifies: anyone can make keys and sign a ModelID.
func rev2FilesJunkSigs(t *testing.T, n *testNode, id string, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		priv, pub, err := crypto.GenerateEd25519Key(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		signer, err := peer.IDFromPublicKey(pub)
		if err != nil {
			t.Fatal(err)
		}
		sig, err := priv.Sign(append([]byte(manifestSigDomain), id...))
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Store.PutSignature(id, signer.String(), sig); err != nil {
			t.Fatal(err)
		}
	}
}

// R2-FILES-1 (what is left of S34). At most 16 signatures are kept for a
// model, and the ones that are kept first stay: Pull stops adding as soon
// as 16 are stored (pull.go, "len(have) >= maxModelSigs"), whoever signed
// the stored ones. The signatures are stored before the first byte is
// fetched and stay when the download stops (pull.go: "what arrived stays
// for the next try").
//
// mallory, a member, offers a model with 16 signatures of keys it made and
// then gives no piece. bob's download fails; the 16 are kept. alice, who
// imported the same file and signed it, then gives bob the model. Her
// signature - the only one of a member bob knows - is not kept, not shown
// and not passed on by bob, for as long as he has the model.
func TestSecurityReview2_FILES_JunkSignaturesKeepAMembersSignatureOut(t *testing.T) {
	a := newNode(t, "alice", 0)
	m := newNode(t, "mallory", 0)
	b := newNode(t, "bob", 0)
	join(t, a, m)
	join(t, a, b)
	waitFor(t, "bob and mallory to be connected", func() bool { return b.Host.Connected(m.ID.ID) })

	// mallory: the same file (same ModelID), 16 signatures of unknown keys,
	// and no file to give.
	id := importModel(t, m, "tiny", 64<<10, false)
	rev2FilesJunkSigs(t, m, id, maxModelSigs)
	if err := os.RemoveAll(m.Weights.Dir(manifest.ID(id))); err != nil {
		t.Fatal(err)
	}
	b.pullOptions = weights.Options{Refresh: 50 * time.Millisecond, StallWait: 500 * time.Millisecond,
		Backoff: 10 * time.Millisecond, BusyWait: 10 * time.Millisecond, Rest: 50 * time.Millisecond}
	if err := b.Pull(ctxT(t), id, nil); err == nil {
		t.Fatal("the download from a member without the file succeeded; the test does not test what it is for")
	}
	kept, err := b.Store.Signatures(id)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("after the download that failed bob keeps %d signatures for the model", len(kept))

	// alice imports the same file: she signs the ModelID and offers it.
	if got := importModel(t, a, "tiny", 64<<10, false); got != id {
		t.Fatalf("alice's import has another ModelID: %s", got)
	}
	if err := b.Pull(ctxT(t), id, nil); err != nil {
		t.Fatalf("the download from alice: %v", err)
	}
	v, err := b.modelView(manifest.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	alice := a.ID.ID.String()
	for _, s := range v.SignedBy {
		if s == alice {
			return // sound
		}
	}
	members := 0
	for _, s := range v.SignedBy {
		if p, err := peer.Decode(s); err == nil && b.Group.IsMember(p) {
			members++
		}
	}
	t.Fatalf("bob downloaded the model from alice, who signed it, and shows %d signatures, %d of them of members; alice's is not among them: "+
		"the signatures a member sent first (keys nobody knows) take every place", len(v.SignedBy), members)
}

// R2-FILES-2 (what is left of S16). The time to write now moves with what
// is written: a member that reads nothing loses its slot after 15 s. A
// member that reads a little keeps it: 64 kB in 15 s is enough, so a piece
// of 4 MiB holds a slot for up to 16 minutes, and nothing bounds the time
// for a whole piece any more (before the fix: two minutes). Four members,
// two streams each, that read about 20 kB/s on each stream hold all 8
// slots; a member that wants the model is told BUSY.
func TestSecurityReview2_FILES_UploadSlotsHeldByReadingSlowly(t *testing.T) {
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
	g := a.groupID()
	piece := func(i uint32) *pb.WeightsRequest {
		return &pb.WeightsRequest{ModelId: id, GroupId: g, What: &pb.WeightsRequest_Piece{Piece: i}}
	}
	ask := func() pb.ErrorCode {
		_, r := reviewP2PWeights(t, c, a, piece(2)) // the last piece: 1 MiB
		var resp pb.WeightsResponse
		if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &resp); err != nil {
			t.Fatalf("no answer to a piece request: %v", err)
		}
		// carol reads what she is sent, so she holds no slot herself.
		if resp.Error == 0 {
			if _, err := io.CopyN(io.Discard, r, int64(resp.PieceLen)); err != nil {
				t.Fatalf("carol's piece did not arrive: %v", err)
			}
		}
		return resp.Error
	}
	if code := ask(); code != 0 {
		t.Fatalf("carol was refused before anything else happened: %s", code)
	}
	// Each of the four asks for two full pieces and reads 96 kB every 5 s.
	var read, cut atomic.Int64
	stop := make(chan struct{})
	defer close(stop)
	for _, m := range slow {
		for i := 0; i < 2; i++ {
			s, r := reviewP2PWeights(t, m, a, piece(uint32(i)))
			_ = s.SetDeadline(time.Now().Add(5 * time.Minute))
			go func(r *bufio.Reader) {
				var resp pb.WeightsResponse
				if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &resp); err != nil || resp.Error != 0 {
					cut.Add(1)
					return
				}
				buf := make([]byte, 96<<10)
				for {
					n, err := io.ReadFull(r, buf)
					read.Add(int64(n))
					if err != nil {
						cut.Add(1)
						return
					}
					select {
					case <-stop:
						return
					case <-time.After(5 * time.Second):
					}
				}
			}(r)
		}
	}
	var answers []pb.ErrorCode
	began := time.Now()
	for _, at := range []time.Duration{2 * time.Second, 22 * time.Second, 45 * time.Second} {
		time.Sleep(time.Until(began.Add(at)))
		answers = append(answers, ask())
	}
	t.Logf("four members read %d kB in 45 s on 8 streams (%d streams were cut): carol is answered %s after 2 s, %s after 22 s, %s after 45 s",
		read.Load()>>10, cut.Load(), answers[0], answers[1], answers[2])
	// Before the fix none of the slow streams was cut, and the test said so
	// here ("the test does not test what it is for"). The fix is that such
	// a stream loses its slot when another member needs one, so that check
	// went: what is asserted below is unchanged.
	if answers[1] != 0 || answers[2] != 0 {
		t.Errorf("four members that read about 20 kB/s on each of two streams hold every upload slot: "+
			"a member that asks for a piece is answered %s after 22 s and %s after 45 s", answers[1], answers[2])
	}
}

// R2-FILES-5 (what is left of S10). After a download the file is read as
// GGUF and compared with the manifest in four fields. The number of
// parameters, which an import takes from the file as well and which the
// reader has at hand (GGUFInfo.ParameterCount), is not compared: a member
// offers a file of a few thousand parameters as a model of 70 billion, and
// that is the size the list of models shows on the node that took it.
func TestSecurityReview2_FILES_ParameterCountIsTheWritersWord(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	var real int64
	id := fixFilesOffer(t, a, "huge", func(m *manifest.Manifest) {
		real = m.ParameterCount
		m.ParameterCount = 70_000_000_000
	})
	join(t, a, b)
	if err := b.Pull(ctxT(t), "huge", nil); err != nil {
		return // sound: the download refuses the model
	}
	v, err := b.modelView(id)
	if err != nil {
		t.Fatal(err)
	}
	if v.Parameters != real {
		t.Fatalf("bob took a file with %d parameters under a manifest that says %d, and shows %d", real, int64(70_000_000_000), v.Parameters)
	}
}
