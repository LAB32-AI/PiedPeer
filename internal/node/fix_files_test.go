package node

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"

	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
	"github.com/LAB32-AI/PiedPeer/internal/store"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
	"github.com/LAB32-AI/PiedPeer/internal/weights"
)

// fixFilesOffer puts a real small GGUF file on a node under a manifest
// that change may alter after it was filled from the file, as a member
// would that writes its own manifest. It returns the ModelID.
func fixFilesOffer(t *testing.T, n *testNode, alias string, change func(*manifest.Manifest), extra ...testutil.FixFilesKV) manifest.ID {
	t.Helper()
	src := filepath.Join(t.TempDir(), "model.gguf")
	if err := testutil.FixFilesWriteGGUF(src, 64<<10, 9, extra); err != nil {
		t.Fatal(err)
	}
	info, err := manifest.ReadGGUF(src)
	if err != nil {
		t.Fatal(err)
	}
	size, sum, pieces, err := manifest.HashFile(src)
	if err != nil {
		t.Fatal(err)
	}
	m := &manifest.Manifest{Version: manifest.Version, Name: alias, Format: "gguf", PieceSize: manifest.PieceSize,
		Files:        []manifest.File{{Path: "model.gguf", Size: size, SHA256: sum, PiecesRoot: manifest.PiecesRoot(pieces)}},
		Architecture: info.Architecture, ParameterCount: info.ParameterCount, Quantization: info.Quantization,
		ContextLength: info.ContextLength, ChatTemplateSHA256: info.ChatTemplateSHA256,
		License: manifest.License{ID: "apache-2.0", Redistribution: manifest.RedistAllowed}}
	change(m)
	canon, id, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range m.Files {
		dst := n.Weights.FilePath(id, f.Path)
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := n.Store.PutModel(store.Model{ID: string(id), Manifest: canon, Complete: true, Seed: true}); err != nil {
		t.Fatal(err)
	}
	if err := n.Store.SetAlias(alias, string(id), false); err != nil {
		t.Fatal(err)
	}
	return id
}

// Finding S10: a real GGUF file under a manifest that describes another
// file is refused after the download, is not kept, and is not loaded by
// the node that holds it either. The same file under a manifest that
// describes it is taken.
func TestDownloadedModelMustMatchItsManifest(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	mainTpl := sha256.Sum256([]byte("{{ messages }}"))
	toolTpl := testutil.FixFilesKV{Key: "tokenizer.chat_template.tool_use", Type: 8, Value: testutil.FixFilesStr("{{ tools }}")}
	cases := map[string]struct {
		change func(*manifest.Manifest)
		want   string
		extra  []testutil.FixFilesKV
	}{
		// A second file that nothing would check.
		"two-files": {change: func(m *manifest.Manifest) {
			f := m.Files[0]
			f.Path = "second.gguf"
			m.Files = append(m.Files, f)
		}, want: "one file"},
		// The first of the parts of a split model: the engine would open the others.
		"split": {change: func(*manifest.Manifest) {}, want: "split",
			extra: []testutil.FixFilesKV{{Key: "split.count", Type: 2, Value: []byte{2, 0}}}},
		// A second template in the file, under a manifest that names the hash of the first only.
		"named-template": {change: func(m *manifest.Manifest) { m.ChatTemplateSHA256 = hex.EncodeToString(mainTpl[:]) }, want: "chat template",
			extra: []testutil.FixFilesKV{toolTpl}},
		// A template that is not text is no GGUF file this node reads.
		"template-number": {change: func(*manifest.Manifest) {}, want: "cannot be read as GGUF",
			extra: []testutil.FixFilesKV{{Key: "tokenizer.chat_template.x", Type: 4, Value: []byte{1, 0, 0, 0}}}},
		"template": {change: func(m *manifest.Manifest) { m.ChatTemplateSHA256 = strings.Repeat("ab", 32) }, want: "chat template"},
		"arch":     {change: func(m *manifest.Manifest) { m.Architecture = "llama" }, want: "architecture"},
		"context":  {change: func(m *manifest.Manifest) { m.ContextLength = 1 << 20 }, want: "context length"},
		"quant":    {change: func(m *manifest.Manifest) { m.Quantization = "F32" }, want: "quantization"},
		"format":   {change: func(m *manifest.Manifest) { m.Format = "safetensors" }, want: "only GGUF"},
		"name":     {change: func(m *manifest.Manifest) { m.Files[0].Path = "model.txt" }, want: "only GGUF"},
	}
	ids := map[string]manifest.ID{}
	for name, c := range cases {
		if name == "template-number" {
			continue // such a file cannot be given a manifest at all, see below
		}
		ids[name] = fixFilesOffer(t, a, name, c.change, c.extra...)
	}
	good := fixFilesOffer(t, a, "good", func(*manifest.Manifest) {})
	// With the hash over both templates, as an import writes it, the file
	// with two templates is taken.
	both := fixFilesOffer(t, a, "both", func(*manifest.Manifest) {}, toolTpl)
	join(t, a, b)
	for name, c := range cases {
		id, ok := ids[name]
		if !ok {
			continue
		}
		err := b.Pull(ctxT(t), name, nil)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s: the download ended with: %v", name, err)
		}
		if _, err := b.Store.GetModel(string(id)); err == nil {
			t.Errorf("%s: the refused model is still in the database", name)
		}
		if _, err := os.Stat(b.Weights.Dir(id)); err == nil {
			t.Errorf("%s: the refused model's files are still on disk", name)
		}
		if err := a.SetServe(ctxT(t), name, true); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: loading on the node that holds it ended with: %v", name, err)
		}
		a.mu.Lock()
		_, made := a.fakes[id]
		a.mu.Unlock()
		if made {
			t.Errorf("%s: an engine was made for the refused model", name)
		}
	}
	if err := b.Pull(ctxT(t), "good", nil); err != nil {
		t.Fatal(err)
	}
	if err := b.SetServe(ctxT(t), string(good), true); err != nil {
		t.Fatal(err)
	}
	if err := b.Pull(ctxT(t), "both", nil); err != nil {
		t.Fatal(err)
	}
	if err := b.SetServe(ctxT(t), string(both), true); err != nil {
		t.Fatal(err)
	}
	// An import refuses the files that a load would refuse.
	for name, want := range map[string]string{"split": "split", "template-number": "not text"} {
		p := filepath.Join(t.TempDir(), "m.gguf")
		if err := testutil.FixFilesWriteGGUF(p, 64<<10, 5, cases[name].extra); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Import(ctxT(t), ImportRequest{Path: p, Alias: "imp-" + name}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("import of %s: %v", name, err)
		}
	}
}

// A stop, or the end of the node, while a model's file is checked before
// its load: no engine is started afterwards.
func TestStopWhileModelFileIsChecked(t *testing.T) {
	for _, how := range []string{"stop", "close"} {
		a := newNode(t, "alice-"+how, 0)
		id := manifest.ID(importModel(t, a, "tiny", 64<<10, false))
		held, release := make(chan struct{}), make(chan struct{})
		a.checkHook = func() {
			close(held)
			<-release
		}
		done := make(chan error, 1)
		go func() { done <- a.SetServe(ctxT(t), "tiny", true) }()
		<-held
		if _, err := a.RemoveModel("tiny"); err == nil {
			t.Errorf("%s: a model that is being loaded was removed", how)
		}
		if how == "stop" {
			a.stopEngine(id)
		} else {
			a.Close()
		}
		close(release)
		if err := <-done; err == nil || !strings.Contains(err.Error(), "stopped") {
			t.Errorf("%s: the load ended with: %v", how, err)
		}
		a.Node.mu.Lock()
		_, running := a.engines[id]
		_, loading := a.loading[id]
		a.Node.mu.Unlock()
		a.mu.Lock()
		f := a.fakes[id]
		a.mu.Unlock()
		if running || loading || f != nil {
			t.Errorf("%s: after the load an engine is there (in the list: %v, being loaded: %v, made: %v)", how, running, loading, f != nil)
		}
		if how == "stop" {
			// The next load is a new one and works.
			a.checkHook = nil
			if err := a.SetServe(ctxT(t), "tiny", true); err != nil {
				t.Errorf("load after the stop: %v", err)
			}
		}
	}
}

// RemoveModel deletes files, record, names, signatures and the groups'
// settings for the model; not while it is loaded or being downloaded.
func TestRemoveModel(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, true)
	join(t, a, b)
	gid := a.Groups.All()[0].ID()
	if err := a.Store.SetGroupModel(gid, id, true, true); err != nil {
		t.Fatal(err)
	}
	if _, err := a.RemoveModel("tiny"); err == nil || !strings.Contains(err.Error(), "loaded") {
		t.Fatalf("a loaded model: %v", err)
	}
	if err := a.SetServe(ctxT(t), "tiny", false); err != nil {
		t.Fatal(err)
	}
	// As while a download of it runs.
	a.Node.mu.Lock()
	a.pulls[manifest.ID(id)] = map[string]bool{}
	a.Node.mu.Unlock()
	if _, err := a.RemoveModel("tiny"); err == nil || !strings.Contains(err.Error(), "downloaded") {
		t.Fatalf("a model that is being downloaded: %v", err)
	}
	if err := a.SetServe(ctxT(t), "tiny", true); err == nil {
		t.Fatal("a model that is held was loaded")
	}
	a.Node.mu.Lock()
	delete(a.pulls, manifest.ID(id))
	a.Node.mu.Unlock()
	if err := a.Store.SetModelFlag(id, "serve", false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(a.Weights.Dir(manifest.ID(id))); err != nil {
		t.Fatal(err)
	}
	got, err := a.RemoveModel("tiny")
	if err != nil || string(got) != id {
		t.Fatalf("remove: %v %v", got, err)
	}
	if _, err := os.Stat(a.Weights.Dir(manifest.ID(id))); err == nil {
		t.Error("the files are still on disk")
	}
	if _, err := a.Store.GetModel(id); err == nil {
		t.Error("the record is still there")
	}
	if _, err := a.Store.ResolveAlias("tiny"); err == nil {
		t.Error("the name is still taken")
	}
	if sigs, _ := a.Store.Signatures(id); len(sigs) != 0 {
		t.Errorf("%d signatures are still there", len(sigs))
	}
	if gm, _ := a.Store.GroupModels(gid); len(gm) != 0 {
		t.Errorf("the group's settings for the model are still there: %v", gm)
	}
	if _, err := a.RemoveModel(id); err == nil {
		t.Error("a model that is gone was removed again")
	}
	// The same file can be imported again, and bob can copy it.
	importModel(t, a, "tiny", 64<<10, false)
	if err := b.Pull(ctxT(t), "tiny", nil); err != nil {
		t.Fatal(err)
	}
}

// A manifest whose piece table is right and whose file hash is wrong: the
// download fetches the file, refuses it, and keeps nothing of the model,
// however often it is tried.
func TestPullOfSelfContradictingManifestLeavesNothing(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := fixFilesOffer(t, a, "bait", func(m *manifest.Manifest) { m.Files[0].SHA256 = strings.Repeat("ab", 32) })
	join(t, a, b)
	for i := 0; i < 2; i++ {
		err := b.Pull(ctxT(t), "bait", nil)
		if err == nil || !errors.Is(err, weights.ErrManifestWrong) {
			t.Fatalf("the download ended with: %v", err)
		}
		if _, err := b.Store.GetModel(string(id)); err == nil {
			t.Error("the refused model is still in the database")
		}
		if sigs, _ := b.Store.Signatures(string(id)); len(sigs) != 0 {
			t.Errorf("%d signatures of the refused model are kept", len(sigs))
		}
		if _, err := os.Stat(b.Weights.Dir(id)); err == nil {
			t.Error("the refused model's folder is still on disk")
		}
	}
}

// A model is removed while members ask for its manifest, piece list and
// pieces without a pause: the node answers every question, with the data
// or with "not found", and does not fall over.
func TestRemoveModelWhileMembersAsk(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	join(t, a, b)
	gid := b.Groups.All()[0].ID()
	stop := make(chan struct{})
	var cur atomic.Value // the ModelID to ask for
	cur.Store("")
	var wg sync.WaitGroup
	var got, refused atomic.Int64
	var gotKind [4]atomic.Int64 // answers with data: manifest, piece list, have, piece
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			src := b.Host.Source(gid, a.ID.ID)
			defer src.Close()
			for {
				select {
				case <-stop:
					return
				default:
				}
				id := manifest.ID(cur.Load().(string))
				if id == "" {
					time.Sleep(time.Millisecond)
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				_, _, _, err1 := b.Host.FetchManifest(ctx, gid, a.ID.ID, id)
				_, err2 := src.PieceTable(ctx, id, 0)
				_, _, err3 := src.Have(ctx, id, 0)
				_, err4 := src.Piece(ctx, id, 0, 0, 64<<10)
				cancel()
				for k, err := range []error{err1, err2, err3, err4} {
					if err == nil {
						gotKind[k].Add(1)
						got.Add(1)
					} else {
						refused.Add(1)
					}
				}
			}
		}()
	}
	for i := 0; i < 15; i++ {
		id := importModel(t, a, "tiny", 64<<10, false)
		cur.Store(id)
		time.Sleep(30 * time.Millisecond)
		if _, err := a.RemoveModel(id); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Removed: now every answer is a refusal.
	var before [4]int64
	for k := range gotKind {
		before[k] = gotKind[k].Load()
	}
	time.Sleep(200 * time.Millisecond)
	for k, what := range []string{"manifest", "piece list", "have", "piece"} {
		// "have" is not counted: the asker believes an answer for a while
		// without asking again (PeerSource.Have), so it is its own memory.
		if d := gotKind[k].Load() - before[k]; d != 0 && what != "have" {
			t.Errorf("%d answers with data (%s) came for a model that was removed", d, what)
		}
	}
	close(stop)
	wg.Wait()
	if got.Load() == 0 || refused.Load() == 0 {
		t.Fatalf("the test did not see both kinds of answer: %d with data, %d refused", got.Load(), refused.Load())
	}
	if _, _, err := a.loadManifest(manifest.ID(cur.Load().(string))); err == nil {
		t.Error("the removed model can still be loaded from the database")
	}
}

// Finding S34: of many signatures for a model at most 16 are sent and
// kept, and those of members of the group come first.
func TestSignaturesOfMembersAreKeptFirst(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "tiny", 64<<10, false)
	for i := 0; i < 40; i++ {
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
		if err := a.Store.PutSignature(id, signer.String(), sig); err != nil {
			t.Fatal(err)
		}
	}
	join(t, a, b)
	if err := b.Pull(ctxT(t), "tiny", nil); err != nil {
		t.Fatal(err)
	}
	sigs, err := b.Store.Signatures(id)
	if err != nil {
		t.Fatal(err)
	}
	if len(sigs) != maxModelSigs {
		t.Fatalf("bob keeps %d signatures, want %d", len(sigs), maxModelSigs)
	}
	found := false
	for _, sg := range sigs {
		found = found || sg.Signer == a.ID.ID.String()
	}
	if !found {
		t.Fatal("the signature of alice, a member of the group, is not among the ones bob kept")
	}
	if v, err := a.modelView(manifest.ID(id)); err != nil || len(v.SignedBy) != maxModelSigs {
		t.Fatalf("alice, who holds 41, shows %d signers: %v", len(v.SignedBy), err)
	}
}

// Finding S16: the offset of a piece request is checked before an upload
// slot is taken, and a request for the last byte of a piece is answered
// with that byte.
func TestPieceOffsetOverTheWire(t *testing.T) {
	a := newNode(t, "alice", 0)
	b := newNode(t, "bob", 0)
	id := importModel(t, a, "big", manifest.PieceSize+5000, false) // two pieces, the second of 5000 bytes
	join(t, a, b)
	m, _, err := a.loadManifest(manifest.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	ask := func(piece, offset uint32) (*pb.WeightsResponse, []byte) {
		s, r := reviewP2PWeights(t, b, a, &pb.WeightsRequest{ModelId: id, GroupId: a.groupID(), Offset: offset,
			What: &pb.WeightsRequest_Piece{Piece: piece}})
		defer s.Reset()
		var resp pb.WeightsResponse
		if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &resp); err != nil {
			t.Fatalf("piece %d offset %d: no answer: %v", piece, offset, err)
		}
		data := make([]byte, resp.PieceLen)
		if _, err := io.ReadFull(r, data); err != nil {
			t.Fatalf("piece %d offset %d: %v", piece, offset, err)
		}
		return &resp, data
	}
	whole, err := a.Weights.ReadPiece(m, manifest.ID(id), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	whole = append([]byte(nil), whole...)
	if resp, data := ask(0, manifest.PieceSize-1); resp.Error != 0 || len(data) != 1 || data[0] != whole[manifest.PieceSize-1] {
		t.Fatalf("the last byte of piece 0: %s, %d bytes", resp.Error, len(data))
	}
	if resp, data := ask(1, 4999); resp.Error != 0 || len(data) != 1 {
		t.Fatalf("the last byte of the short piece: %s, %d bytes", resp.Error, len(data))
	}
	if resp, data := ask(0, 0); resp.Error != 0 || string(data) != string(whole) {
		t.Fatalf("a whole piece: %s, %d bytes", resp.Error, len(data))
	}
	// Refused without a slot: far more such requests than there are
	// slots, and a piece is still sent afterwards.
	var s network.Stream
	var r *bufio.Reader
	for i := 0; i < 20; i++ {
		for _, c := range [][2]uint32{{1, 5000}, {0, manifest.PieceSize}, {1, 1 << 31}, {2, 0}, {1 << 31, 0}} {
			req := &pb.WeightsRequest{ModelId: id, GroupId: a.groupID(), Offset: c[1], What: &pb.WeightsRequest_Piece{Piece: c[0]}}
			if s == nil {
				s, r = reviewP2PWeights(t, b, a, req)
			} else if _, err := protodelim.MarshalTo(s, req); err != nil {
				t.Fatal(err)
			}
			var resp pb.WeightsResponse
			if err := (protodelim.UnmarshalOptions{MaxSize: 64 << 10}).UnmarshalFrom(r, &resp); err != nil {
				t.Fatalf("piece %d offset %d: %v", c[0], c[1], err)
			}
			if resp.Error != pb.ErrorCode_BAD_REQUEST && resp.Error != pb.ErrorCode_NOT_FOUND || resp.PieceLen != 0 {
				t.Fatalf("piece %d offset %d: answered %s with %d bytes", c[0], c[1], resp.Error, resp.PieceLen)
			}
		}
	}
	if resp, data := ask(1, 0); resp.Error != 0 || len(data) != 5000 {
		t.Fatalf("after the refused requests: %s, %d bytes", resp.Error, len(data))
	}
	// Bob holds both slots a member may have (two pieces it does not
	// read). A request that cannot be served is still told so, not BUSY:
	// it is checked before a slot is looked for.
	for i := 0; i < 2; i++ {
		reviewP2PWeights(t, b, a, &pb.WeightsRequest{ModelId: id, GroupId: a.groupID(), What: &pb.WeightsRequest_Piece{Piece: 0}})
	}
	time.Sleep(500 * time.Millisecond)
	if resp, _ := ask(1, 0); resp.Error != pb.ErrorCode_BUSY {
		t.Fatalf("with both slots held a piece request is answered %s", resp.Error)
	}
	if resp, _ := ask(1, 5000); resp.Error != pb.ErrorCode_BAD_REQUEST {
		t.Fatalf("with both slots held an offset outside the piece is answered %s", resp.Error)
	}
}
