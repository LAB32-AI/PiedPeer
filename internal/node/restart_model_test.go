package node

import (
	"testing"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
)

// A node that holds a model and is started again must read that model's
// record without failing. Before the fix the first loadManifest after a
// start wrote into a map that was never made (the store's counter of model
// changes and the node's copy of it are both 0 then), which stopped the
// node, or left a lock held so that every later status call hung. Found by
// the 2-hour run of real processes on 2026-12-29 (scripts/soak).
func TestNodeWithAModelStartsAgain(t *testing.T) {
	a := newNode(t, "a", 0)
	id := importModel(t, a, "smol", 1<<20, false)
	b := restart(t, a)
	for i := 0; i < 2; i++ { // the second call hung when the first had failed
		m, rec, err := b.loadManifest(manifest.ID(id))
		if err != nil || m == nil || rec == nil {
			t.Fatalf("call %d: the model's record is not read after a restart: %v", i+1, err)
		}
	}
}
