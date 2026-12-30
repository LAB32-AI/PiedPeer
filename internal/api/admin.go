package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/LAB32-AI/PiedPeer/internal/manifest"
	"github.com/LAB32-AI/PiedPeer/internal/node"
)

func readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	return readJSONMax(w, r, v, 64<<10)
}

// readJSONMax is readJSON for the few requests that carry more text.
func readJSONMax(w http.ResponseWriter, r *http.Request, v any, max int64) bool {
	// The whole body is read, under the time limits, before it is decoded:
	// nothing of it is left for net/http to wait for.
	tb := newTimedBody(w, http.MaxBytesReader(w, r.Body, max))
	body, err := io.ReadAll(tb)
	if err != nil {
		writeError(w, 400, "invalid_json", "bad request body: too large, or it did not arrive in time")
		return false
	}
	tb.done()
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, 400, "invalid_json", "bad request body: "+err.Error())
		return false
	}
	return true
}

func fail(w http.ResponseWriter, err error) bool {
	if err == nil {
		return false
	}
	writeError(w, 400, "failed", err.Error())
	return true
}

func (s *Server) adminRoutes(mux *http.ServeMux) {
	n := s.N
	ok := map[string]bool{"ok": true}

	mux.HandleFunc("GET /admin/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, n.Status())
	})
	mux.HandleFunc("POST /admin/pause", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Paused bool `json:"paused"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		n.SetPaused(req.Paused)
		n.Log.Info("sharing pause switch changed", "paused", req.Paused)
		writeJSON(w, 200, map[string]bool{"paused": req.Paused})
	})
	mux.HandleFunc("GET /admin/models", func(w http.ResponseWriter, r *http.Request) {
		views, err := n.AllModels(r.Context())
		if fail(w, err) {
			return
		}
		writeJSON(w, 200, views)
	})
	mux.HandleFunc("POST /admin/models/import", func(w http.ResponseWriter, r *http.Request) {
		var req node.ImportRequest
		if !readJSON(w, r, &req) {
			return
		}
		v, err := n.Import(r.Context(), req)
		if fail(w, err) {
			return
		}
		writeJSON(w, 200, v)
	})
	mux.HandleFunc("POST /admin/models/serve", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string `json:"model"`
			Serve bool   `json:"serve"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		if fail(w, n.SetServe(r.Context(), req.Model, req.Serve)) {
			return
		}
		writeJSON(w, 200, ok)
	})
	mux.HandleFunc("POST /admin/models/alias", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Alias string `json:"alias"`
			Model string `json:"model"`
			Force bool   `json:"force"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		if _, err := n.Store.GetModel(req.Model); fail(w, err) {
			return
		}
		if fail(w, n.Store.SetAlias(req.Alias, req.Model, req.Force)) {
			return
		}
		writeJSON(w, 200, ok)
	})
	// Deletes a model's files and records. No request body.
	mux.HandleFunc("DELETE /admin/models/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !manifest.ValidID(id) {
			writeError(w, 400, "bad_model_id", "the model is named by its full ModelID")
			return
		}
		if _, err := n.RemoveModel(id); fail(w, err) {
			return
		}
		writeJSON(w, 200, ok)
	})
	// Pull streams progress as one JSON object per line.
	mux.HandleFunc("POST /admin/models/pull", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string `json:"model"`
			Group string `json:"group"` // "" = any group that offers it
		}
		if !readJSON(w, r, &req) {
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.WriteHeader(200)
		enc := json.NewEncoder(w)
		fl, _ := w.(http.Flusher)
		emit := func(p node.PullProgress) {
			_ = enc.Encode(p)
			if fl != nil {
				fl.Flush()
			}
		}
		if err := n.Pull(r.Context(), req.Model, req.Group, emit); err != nil {
			emit(node.PullProgress{Error: err.Error()})
		}
	})
	// Every group call names its group: an ID, the end of an ID, or a name
	// only one group has. With exactly one group it may be left empty.
	mux.HandleFunc("POST /admin/group/create", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Name     string `json:"name"`
			ShareAll bool   `json:"share_all"` // the new group may use every model here
		}
		if !readJSON(w, r, &req) {
			return
		}
		g, err := n.GroupCreate(req.Name, req.ShareAll)
		if fail(w, err) {
			return
		}
		writeJSON(w, 200, map[string]string{"group_id": g.ID()})
	})
	mux.HandleFunc("POST /admin/group/invite", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Group      string `json:"group"`
			TTLSeconds int    `json:"ttl_seconds"`
			Uses       int    `json:"uses"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		ttl := time.Duration(req.TTLSeconds) * time.Second
		tok, id, err := n.GroupInvite(req.Group, ttl, req.Uses)
		if fail(w, err) {
			return
		}
		// "message" is the token inside a short text the owner can send as it is.
		writeJSON(w, 200, map[string]any{"token": tok, "invite_id": id, "message": InviteMessage(tok, req.Uses, ttl)})
	})
	mux.HandleFunc("GET /admin/group/invites", func(w http.ResponseWriter, r *http.Request) {
		inv, err := n.GroupInvites(r.URL.Query().Get("group"))
		if fail(w, err) {
			return
		}
		writeJSON(w, 200, inv)
	})
	mux.HandleFunc("POST /admin/group/revoke", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Group    string `json:"group"`
			InviteID string `json:"invite_id"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		if fail(w, n.GroupRevoke(req.Group, req.InviteID)) {
			return
		}
		writeJSON(w, 200, ok)
	})
	mux.HandleFunc("POST /admin/group/join", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Token    string `json:"token"`
			ShareAll bool   `json:"share_all"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		g, err := n.GroupJoin(r.Context(), req.Token, req.ShareAll)
		if fail(w, err) {
			return
		}
		writeJSON(w, 200, map[string]string{"group_id": g.ID()})
	})
	mux.HandleFunc("POST /admin/group/remove", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Group string `json:"group"`
			Peer  string `json:"peer"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		if fail(w, n.GroupRemove(req.Group, req.Peer)) {
			return
		}
		writeJSON(w, 200, ok)
	})
	mux.HandleFunc("POST /admin/group/relay", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Group  string   `json:"group"`
			Add    []string `json:"add"`
			Remove string   `json:"remove"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		var err error
		if req.Remove != "" {
			err = n.GroupRelayRemove(req.Group, req.Remove)
		} else {
			err = n.GroupRelayAdd(req.Group, req.Add)
		}
		if fail(w, err) {
			return
		}
		writeJSON(w, 200, n.Status())
	})
	// What the user chose for one group: pause, limits, sharing everything,
	// and whether this computer's own requests may go there.
	mux.HandleFunc("POST /admin/group/settings", func(w http.ResponseWriter, r *http.Request) {
		// Only the settings named in "patch" change; the node merges them
		// into what is stored, so a page with an old copy cannot undo a
		// change made elsewhere.
		var req struct {
			Group string                     `json:"group"`
			Patch map[string]json.RawMessage `json:"patch"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		s, err := n.PatchGroupSettings(req.Group, req.Patch)
		if fail(w, err) {
			return
		}
		n.Log.Info("group settings changed", "fields", len(req.Patch), "paused", s.Paused, "share_all", s.ShareAll)
		writeJSON(w, 200, s)
	})
	// What one group may do with one model (used when the group does not
	// share everything).
	mux.HandleFunc("POST /admin/group/model", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Group    string `json:"group"`
			Model    string `json:"model"`
			Use      bool   `json:"use"`
			Download bool   `json:"download"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		if fail(w, n.SetGroupModel(req.Group, req.Model, req.Use, req.Download)) {
			return
		}
		writeJSON(w, 200, ok)
	})
	mux.HandleFunc("POST /admin/group/leave", func(w http.ResponseWriter, r *http.Request) {
		// "now": an owner that closes a group does not go on trying to
		// tell members and relays that cannot be reached at this moment.
		var req struct {
			Group string `json:"group"`
			Now   bool   `json:"now"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		if fail(w, n.GroupLeave(req.Group, req.Now)) {
			return
		}
		writeJSON(w, 200, ok)
	})
	mux.HandleFunc("POST /admin/group/ended/dismiss", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Group string `json:"group"` // empty: every notice
		}
		if !readJSON(w, r, &req) {
			return
		}
		if fail(w, n.DismissEnded(req.Group)) {
			return
		}
		writeJSON(w, 200, ok)
	})
	// Messages between group members. The page waits on /wait and then
	// reads what changed.
	mux.HandleFunc("GET /admin/notes", func(w http.ResponseWriter, r *http.Request) {
		v, err := n.NotesOverview(r.URL.Query().Get("group"))
		if fail(w, err) {
			return
		}
		writeJSON(w, 200, v)
	})
	mux.HandleFunc("GET /admin/notes/wait", func(w http.ResponseWriter, r *http.Request) {
		rev, _ := strconv.ParseInt(r.URL.Query().Get("rev"), 10, 64)
		ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
		defer cancel()
		writeJSON(w, 200, map[string]int64{"rev": n.NotesWait(ctx, rev)})
	})
	mux.HandleFunc("GET /admin/notes/thread", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		before, _ := strconv.ParseInt(q.Get("before"), 10, 64)
		limit, _ := strconv.Atoi(q.Get("limit"))
		v, err := n.NoteThread(q.Get("group"), q.Get("with"), before, limit)
		if fail(w, err) {
			return
		}
		writeJSON(w, 200, v)
	})
	mux.HandleFunc("POST /admin/notes/send", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Group string `json:"group"`
			To    string `json:"to"`
			Text  string `json:"text"`
			// "" for a written message. "question" and "answer": what was
			// asked of a model from the room and what came back; about is
			// the model's name.
			Kind  string `json:"kind"`
			About string `json:"about"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		v, err := n.SendNoteKind(req.Group, req.To, req.Kind, req.Text, req.About)
		if fail(w, err) {
			return
		}
		writeJSON(w, 200, v)
	})
	// A saved chat, sent to the room or to one member as a row of messages.
	mux.HandleFunc("POST /admin/notes/share", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Group string          `json:"group"`
			To    string          `json:"to"`
			Title string          `json:"title"`
			Parts []node.ChatPart `json:"parts"`
		}
		// A chat at the limit is NoteMaxShare messages of NoteMaxText
		// bytes; as JSON it can be a few times that.
		if !readJSONMax(w, r, &req, 4*node.NoteMaxShare*node.NoteMaxText) {
			return
		}
		count, err := n.ShareChat(req.Group, req.To, req.Title, req.Parts)
		if fail(w, err) {
			return
		}
		n.Log.Info("a chat was shared", "to_room", req.To == "" || req.To == "room", "messages", count)
		writeJSON(w, 200, map[string]int{"messages": count})
	})
	mux.HandleFunc("GET /admin/notes/settings", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]int{"keep_days": n.NoteKeepDays()})
	})
	// How long this computer keeps messages.
	mux.HandleFunc("POST /admin/notes/settings", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			KeepDays int `json:"keep_days"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		if fail(w, n.SetNoteKeepDays(req.KeepDays)) {
			return
		}
		n.Log.Info("messages are now kept for a new number of days", "days", req.KeepDays)
		writeJSON(w, 200, map[string]int{"keep_days": n.NoteKeepDays()})
	})
	mux.HandleFunc("POST /admin/notes/read", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Group string `json:"group"`
			With  string `json:"with"`
		}
		if !readJSON(w, r, &req) {
			return
		}
		if fail(w, n.MarkNotesRead(req.Group, req.With)) {
			return
		}
		writeJSON(w, 200, ok)
	})
	mux.HandleFunc("POST /admin/notes/delete", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Group string `json:"group"`
			With  string `json:"with"` // "room", a peer ID, or "all" (every conversation of the group)
		}
		if !readJSON(w, r, &req) {
			return
		}
		if fail(w, n.DeleteNotes(req.Group, req.With)) {
			return
		}
		writeJSON(w, 200, ok)
	})
}
