package api

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/node"
	"github.com/LAB32-AI/PiedPeer/internal/testutil"
)

// DELETE /admin/models/{id} removes a model that is neither loaded nor
// being downloaded; it needs the admin token and a full ModelID.
func TestAdminDeleteModel(t *testing.T) {
	s, n, _ := startNode(t, nil)
	p := filepath.Join(t.TempDir(), "other.gguf")
	if err := testutil.WriteGGUF(p, 64<<10, 11); err != nil {
		t.Fatal(err)
	}
	v, err := n.Import(t.Context(), node.ImportRequest{Path: p, Alias: "other"})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := n.Store.ResolveAlias("tiny")
	if err != nil {
		t.Fatal(err)
	}
	tok, err := AdminToken(n.Cfg.DataDir)
	if err != nil {
		t.Fatal(err)
	}
	auth := map[string]string{"Authorization": "Bearer " + tok}
	dir := n.Weights.Dir(manifest.ID(v.ID))

	if resp, _ := do(t, s, "DELETE", "/admin/models/"+v.ID, "", nil); resp.StatusCode != 401 {
		t.Fatalf("without the token: %d", resp.StatusCode)
	}
	if resp, _ := do(t, s, "DELETE", "/admin/models/"+v.ID, "", map[string]string{"Authorization": "Bearer " + tok, "Origin": "http://evil.example"}); resp.StatusCode != 403 {
		t.Fatalf("from another origin: %d", resp.StatusCode)
	}
	for _, bad := range []string{"other", "..%2f..%2fx", strings.Repeat("A", 64), v.ID[:63]} {
		if resp, body := do(t, s, "DELETE", "/admin/models/"+bad, "", auth); resp.StatusCode != 400 {
			t.Fatalf("id %q: %d %s", bad, resp.StatusCode, body)
		}
	}
	if resp, body := do(t, s, "DELETE", "/admin/models/"+strings.Repeat("0", 64), "", auth); resp.StatusCode != 400 || !strings.Contains(body, "not on this node") {
		t.Fatalf("a model that is not here: %d %s", resp.StatusCode, body)
	}
	if resp, body := do(t, s, "DELETE", "/admin/models/"+loaded, "", auth); resp.StatusCode != 400 || !strings.Contains(body, "loaded") {
		t.Fatalf("a loaded model: %d %s", resp.StatusCode, body)
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("the model's files went before it was deleted: %v", err)
	}
	if resp, body := do(t, s, "DELETE", "/admin/models/"+v.ID, "", auth); resp.StatusCode != 200 {
		t.Fatalf("delete: %d %s", resp.StatusCode, body)
	}
	if _, err := os.Stat(dir); err == nil {
		t.Fatal("the model's files are still on disk")
	}
	if _, err := n.Store.GetModel(v.ID); err == nil {
		t.Fatal("the model is still in the database")
	}
	if _, err := n.Store.ResolveAlias("other"); err == nil {
		t.Fatal("the model's name is still taken")
	}
	if _, err := n.Store.GetModel(loaded); err != nil {
		t.Fatalf("the other model went too: %v", err)
	}
}
