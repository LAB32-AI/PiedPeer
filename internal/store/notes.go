package store

import (
	"database/sql"
	"errors"
	"strings"
)

// Notes are the text messages group members write to each other. A
// conversation is the group's room (RoomConv) or one other member (their
// peer ID). The text is stored as written; it is never logged.
const notesSchema = `
CREATE TABLE IF NOT EXISTS notes (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, -- local arrival order
  id BLOB NOT NULL UNIQUE,
  group_id TEXT NOT NULL,
  conv TEXT NOT NULL,
  sender TEXT NOT NULL,
  sent_ms INTEGER NOT NULL,
  text TEXT NOT NULL,
  raw BLOB NOT NULL, -- the signed note exactly as its author made it
  mine INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS notes_conv ON notes (group_id, conv, sent_ms);
-- For the limit on what one author can make a node store.
CREATE INDEX IF NOT EXISTS notes_sender ON notes (group_id, conv, sender, sent_ms);
-- The notes this node wrote. They are few among the notes of a large
-- group, and what is asked about them (who has not got which) is asked for
-- every link every half minute: without this each such question read the
-- whole room (docs/PERF-REVIEW.md F7).
CREATE INDEX IF NOT EXISTS notes_mine ON notes (group_id, conv, sent_ms, id) WHERE mine=1;
-- Which members are known to hold a note this node wrote.
CREATE TABLE IF NOT EXISTS note_delivery (
  id BLOB NOT NULL,
  peer_id TEXT NOT NULL,
  PRIMARY KEY (id, peer_id)
);
-- Per conversation: how far the user has read, and the time before which
-- the user deleted everything (older copies are not taken back).
CREATE TABLE IF NOT EXISTS note_conv (
  group_id TEXT NOT NULL,
  conv TEXT NOT NULL,
  read_seq INTEGER NOT NULL DEFAULT 0,
  cleared_ms INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (group_id, conv)
);
-- Notes the user deleted that are dated after the moment of deleting (an
-- author's clock may be ahead). cleared_ms does not cover them, so they
-- are refused by ID: until the conversation is deleted again after their
-- time, or they are older than notes are kept.
CREATE TABLE IF NOT EXISTS note_gone (
  id BLOB PRIMARY KEY,
  group_id TEXT NOT NULL,
  conv TEXT NOT NULL,
  sent_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS note_gone_conv ON note_gone (group_id, conv, sent_ms);
`

// noteGoneMax is the most deleted notes dated ahead that are remembered for
// one conversation. Beyond it the ones dated furthest ahead are forgotten:
// such a note is stored again if a member sends it again.
const noteGoneMax = 4096

const RoomConv = "room"

type Note struct {
	Seq       int64
	ID        []byte
	Group     string
	Conv      string
	Sender    string
	SentMs    int64
	Text      string
	Raw       []byte
	Mine      bool
	Kind      int    // 0 is a written message; other values are in the wire format (NoteKind)
	About     string // what a note of another kind is about
	Delivered int    // members known to hold it; filled by NoteThread
}

// NoteLastEvent is the highest kind that is a group event: such notes are
// lines in the room, not messages, and never count as unread.
const NoteLastEvent = 6

// PutNote stores a note unless it is already there or the user deleted that
// part of the conversation. It keeps at most maxPerSender notes of one
// author per conversation, dropping that author's oldest, so no member can
// fill the disk. It reports whether the note is in the table afterwards.
func (s *Store) PutNote(n Note, maxPerSender int) (bool, error) {
	st, err := s.PutNotes([]Note{n}, maxPerSender)
	if err != nil {
		return false, err
	}
	return st[0] != NoteRefused, nil
}

// What PutNotes did with a note.
const (
	NoteRefused = iota // deleted by the user before, or its author is over the limit
	NoteNew
	NoteHeld // was stored already
)

// PutNotes stores several notes in one transaction, so that a batch from
// a member costs one write to the disk, and says for each what happened.
func (s *Store) PutNotes(notes []Note, maxPerSender int) ([]int, error) {
	for _, n := range notes {
		if n.Mine {
			s.mine.Store(2)
			break
		}
	}
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	out := make([]int, len(notes))
	for i, n := range notes {
		if out[i], err = putNoteTx(tx, n, maxPerSender); err != nil {
			return nil, err
		}
	}
	return out, tx.Commit()
}

// ownNotes says whether this node has written a note at all: 0 not looked
// yet, 1 none, 2 some. Every connected member is asked about regularly
// (UndeliveredNotes); a node that never wrote anything, or the owner of a
// large group with a thousand connections, must not go to the database
// for each. Found by the simulation of 1,000 nodes: those questions kept
// the owner's database busy and joins waited for it (2026-12-26).
func (s *Store) ownNotes() bool {
	switch s.mine.Load() {
	case 1:
		return false
	case 2:
		return true
	}
	var some bool
	if err := s.db.QueryRow(`SELECT EXISTS (SELECT 1 FROM notes WHERE mine=1)`).Scan(&some); err != nil {
		return true
	}
	if some {
		s.mine.Store(2)
	} else {
		s.mine.CompareAndSwap(0, 1)
	}
	return some
}

func putNoteTx(tx *sql.Tx, n Note, maxPerSender int) (int, error) {
	var cleared int64
	err := tx.QueryRow(`SELECT cleared_ms FROM note_conv WHERE group_id=? AND conv=?`, n.Group, n.Conv).Scan(&cleared)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	if n.SentMs <= cleared {
		return NoteRefused, nil
	}
	// Only a conversation that was deleted has notes that are refused by ID.
	if cleared > 0 {
		var gone int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM note_gone WHERE id=?`, n.ID).Scan(&gone); err != nil {
			return 0, err
		}
		if gone > 0 {
			return NoteRefused, nil
		}
	}
	res, err := tx.Exec(`INSERT OR IGNORE INTO notes (id, group_id, conv, sender, sent_ms, text, raw, mine, kind, about) VALUES (?,?,?,?,?,?,?,?,?,?)`,
		n.ID, n.Group, n.Conv, n.Sender, n.SentMs, n.Text, n.Raw, n.Mine, n.Kind, n.About)
	if err != nil {
		return 0, err
	}
	if added, _ := res.RowsAffected(); added == 0 {
		return NoteHeld, nil
	}
	// Only an author with more notes than the limit loses its oldest ones.
	var count int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM notes WHERE group_id=? AND conv=? AND sender=?`, n.Group, n.Conv, n.Sender).Scan(&count); err != nil {
		return 0, err
	}
	if count <= maxPerSender {
		return NoteNew, nil
	}
	if _, err := tx.Exec(`DELETE FROM notes WHERE group_id=? AND conv=? AND sender=? AND seq NOT IN (
		SELECT seq FROM notes WHERE group_id=? AND conv=? AND sender=? ORDER BY sent_ms DESC, id DESC LIMIT ?)`,
		n.Group, n.Conv, n.Sender, n.Group, n.Conv, n.Sender, maxPerSender); err != nil {
		return 0, err
	}
	var kept int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM notes WHERE id=?`, n.ID).Scan(&kept); err != nil {
		return 0, err
	}
	if kept == 1 {
		return NoteNew, nil
	}
	return NoteRefused, nil
}

// HasNote reports whether a note is stored.
func (s *Store) HasNote(id []byte) bool {
	var one int
	return s.rd.QueryRow(`SELECT 1 FROM notes WHERE id=?`, id).Scan(&one) == nil
}

// WaitingNotes lists the members that notes of this node, written to
// exactly them after sinceMs, have not reached yet, with the group.
func (s *Store) WaitingNotes(sinceMs int64, limit int) (out [][2]string, err error) {
	if !s.ownNotes() {
		return nil, nil
	}
	rows, err := s.rd.Query(`SELECT DISTINCT n.group_id, n.conv FROM notes n
		WHERE n.mine=1 AND n.conv != ? AND n.sent_ms > ?
		AND NOT EXISTS (SELECT 1 FROM note_delivery d WHERE d.id = n.id AND d.peer_id = n.conv)
		LIMIT ?`, RoomConv, sinceMs, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var g, p string
		if err := rows.Scan(&g, &p); err != nil {
			return nil, err
		}
		out = append(out, [2]string{g, p})
	}
	return out, rows.Err()
}

func scanNotes(rows *sql.Rows) ([]Note, error) {
	defer rows.Close()
	var out []Note
	for rows.Next() {
		var n Note
		if err := rows.Scan(&n.Seq, &n.ID, &n.Group, &n.Conv, &n.Sender, &n.SentMs, &n.Text, &n.Raw, &n.Mine, &n.Kind, &n.About, &n.Delivered); err != nil {
			return nil, err
		}
		out = append(out, n)
	}
	return out, rows.Err()
}

const noteCols = `n.seq, n.id, n.group_id, n.conv, n.sender, n.sent_ms, n.text, n.raw, n.mine, n.kind, n.about`

// NoteThread returns up to limit notes of a conversation, oldest first,
// ending before beforeMs (0 means the newest).
func (s *Store) NoteThread(group, conv string, beforeMs int64, limit int) ([]Note, error) {
	if beforeMs <= 0 {
		beforeMs = 1<<62 - 1
	}
	rows, err := s.rd.Query(`SELECT * FROM (SELECT `+noteCols+`,
		(SELECT COUNT(*) FROM note_delivery d WHERE d.id = n.id) AS delivered
		FROM notes n WHERE n.group_id=? AND n.conv=? AND n.sent_ms < ?
		ORDER BY n.sent_ms DESC, n.id DESC LIMIT ?) ORDER BY sent_ms, id`, group, conv, beforeMs, limit)
	if err != nil {
		return nil, err
	}
	return scanNotes(rows)
}

// NotePlace is a place in the order in which room notes are handed out:
// by time, then by ID. The zero value is the start.
type NotePlace struct {
	Ms int64
	ID []byte
}

// RoomNotes calls fn for every room note sent after sinceMs, oldest first,
// until fn returns false.
func (s *Store) RoomNotes(group string, sinceMs int64, fn func(id, raw []byte, sender string) bool) error {
	return s.RoomNotesAfter(group, sinceMs, NotePlace{}, fn)
}

// RoomNotesAfter is RoomNotes for the notes behind a place.
func (s *Store) RoomNotesAfter(group string, sinceMs int64, after NotePlace, fn func(id, raw []byte, sender string) bool) error {
	if len(after.ID) > 0 && after.Ms > sinceMs {
		sinceMs = after.Ms - 1
	}
	rows, err := s.rd.Query(`SELECT id, raw, sender FROM notes WHERE group_id=? AND conv=? AND sent_ms > ?
		AND (? IS NULL OR sent_ms > ? OR (sent_ms = ? AND id > ?)) ORDER BY sent_ms, id`,
		group, RoomConv, sinceMs, after.id(), after.Ms, after.Ms, after.id())
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, raw []byte
		var sender string
		if err := rows.Scan(&id, &raw, &sender); err != nil {
			return err
		}
		if !fn(id, raw, sender) {
			break
		}
	}
	return rows.Err()
}

// id is the place's ID as a query takes it: NULL at the start.
func (p NotePlace) id() any {
	if len(p.ID) == 0 {
		return nil
	}
	return p.ID
}

// RoomNotesByID calls fn for each of the listed room notes that is stored,
// was sent after sinceMs and is behind the place after, in the order of
// the list, until fn returns false.
func (s *Store) RoomNotesByID(group string, sinceMs int64, after NotePlace, ids [][]byte, fn func(raw []byte, sender string) bool) error {
	if len(ids) == 0 {
		return nil
	}
	st, err := s.rd.Prepare(`SELECT raw, sender FROM notes WHERE id=? AND group_id=? AND conv=? AND sent_ms > ?
		AND (? IS NULL OR sent_ms > ? OR (sent_ms = ? AND id > ?))`)
	if err != nil {
		return err
	}
	defer st.Close()
	for _, id := range ids {
		var raw []byte
		var sender string
		switch err := st.QueryRow(id, group, RoomConv, sinceMs, after.id(), after.Ms, after.Ms, after.id()).Scan(&raw, &sender); {
		case errors.Is(err, sql.ErrNoRows):
			continue
		case err != nil:
			return err
		}
		if !fn(raw, sender) {
			break
		}
	}
	return nil
}

// RoomNoteIDs returns the IDs of the room notes sent after sinceMs, oldest
// first: what a node tells a member it holds when it asks for the rest.
// After them come the IDs of the room notes the user deleted that are
// remembered by ID (note_gone): they were received, and a member must not
// send them again at every sync. A deleted note that the time of deleting
// covers is not asked for in the first place.
func (s *Store) RoomNoteIDs(group string, sinceMs int64) ([][]byte, error) {
	var ids [][]byte
	for _, q := range []string{
		`SELECT id FROM notes WHERE group_id=? AND conv=? AND sent_ms > ? ORDER BY sent_ms, id`,
		`SELECT id FROM note_gone WHERE group_id=? AND conv=? AND sent_ms > ? ORDER BY sent_ms, id`,
	} {
		rows, err := s.rd.Query(q, group, RoomConv, sinceMs)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id []byte
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, err
			}
			ids = append(ids, id)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return nil, err
		}
	}
	return ids, nil
}

// UndeliveredNotes lists notes this node wrote that a member is not known
// to hold: its room notes and its notes to that member. Oldest first.
//
// With room false only the notes to that member itself are returned: in a
// large group the room reaches a member through others, and only a node's
// links are handed its room notes directly.
func (s *Store) UndeliveredNotes(group, peerID string, room bool, sinceMs int64, limit int) ([]Note, error) {
	if !s.ownNotes() {
		return nil, nil
	}
	roomConv := RoomConv
	if !room {
		roomConv = peerID
	}
	// INDEXED BY: without it SQLite takes the index of all notes of the
	// conversation, because the answer needs columns that are in neither.
	rows, err := s.rd.Query(`SELECT `+noteCols+`, 0 FROM notes n INDEXED BY notes_mine
		WHERE n.group_id=? AND n.mine=1 AND n.conv IN (?, ?) AND n.sent_ms > ?
		AND NOT EXISTS (SELECT 1 FROM note_delivery d WHERE d.id = n.id AND d.peer_id = ?)
		ORDER BY n.sent_ms, n.id LIMIT ?`, group, roomConv, peerID, sinceMs, peerID, limit)
	if err != nil {
		return nil, err
	}
	return scanNotes(rows)
}

// MarkNotesDelivered records that a member holds the given notes. Only notes
// this node wrote in the given group are recorded, so a member of one group
// cannot settle the delivery of a note of another; it reports whether
// anything was new.
func (s *Store) MarkNotesDelivered(group string, ids [][]byte, peerID string) (bool, error) {
	if len(ids) == 0 || !s.ownNotes() {
		return false, nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	// A member that asks for the room lists every note it holds, up to
	// tens of thousands; only this node's own can be recorded. They are
	// read once, and the others cost no statement each.
	own := map[string]bool{}
	rows, err := tx.Query(`SELECT id FROM notes WHERE mine=1 AND group_id=?`, group)
	if err != nil {
		return false, err
	}
	for rows.Next() {
		var id []byte
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return false, err
		}
		own[string(id)] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return false, err
	}
	changed := false
	for _, id := range ids {
		if !own[string(id)] {
			continue
		}
		res, err := tx.Exec(`INSERT OR IGNORE INTO note_delivery (id, peer_id)
			SELECT id, ? FROM notes WHERE id=? AND mine=1 AND group_id=?`, peerID, id, group)
		if err != nil {
			return false, err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			changed = true
		}
	}
	return changed, tx.Commit()
}

// NoteConv is the state of one conversation for the overview.
type NoteConv struct {
	Conv       string
	Count      int
	Unread     int
	Waiting    int // notes of ours the other member does not hold yet (not used for the room)
	LastText   string
	LastSender string
	LastMs     int64
	LastKind   int
	LastAbout  string
}

// NoteConvs returns every conversation of a group that has notes.
func (s *Store) NoteConvs(group string) (map[string]NoteConv, error) {
	rows, err := s.rd.Query(`SELECT n.conv, COUNT(*),
		SUM(CASE WHEN n.mine=0 AND n.kind > ? AND n.seq > COALESCE(c.read_seq, 0) THEN 1 ELSE 0 END)
		+ SUM(CASE WHEN n.mine=0 AND n.kind = 0 AND n.seq > COALESCE(c.read_seq, 0) THEN 1 ELSE 0 END),
		SUM(CASE WHEN n.mine=1 AND n.conv <> ? AND NOT EXISTS
			(SELECT 1 FROM note_delivery d WHERE d.id = n.id AND d.peer_id = n.conv) THEN 1 ELSE 0 END)
		FROM notes n LEFT JOIN note_conv c ON c.group_id = n.group_id AND c.conv = n.conv
		WHERE n.group_id=? GROUP BY n.conv`, NoteLastEvent, RoomConv, group)
	if err != nil {
		return nil, err
	}
	out := map[string]NoteConv{}
	for rows.Next() {
		var c NoteConv
		if err := rows.Scan(&c.Conv, &c.Count, &c.Unread, &c.Waiting); err != nil {
			rows.Close()
			return nil, err
		}
		out[c.Conv] = c
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for conv, c := range out {
		err := s.rd.QueryRow(`SELECT text, sender, sent_ms, kind, about FROM notes WHERE group_id=? AND conv=? ORDER BY sent_ms DESC, id DESC LIMIT 1`,
			group, conv).Scan(&c.LastText, &c.LastSender, &c.LastMs, &c.LastKind, &c.LastAbout)
		if err != nil {
			return nil, err
		}
		out[conv] = c
	}
	return out, nil
}

// MarkNotesRead records that the user has seen everything in a conversation.
func (s *Store) MarkNotesRead(group, conv string) error {
	_, err := s.db.Exec(`INSERT INTO note_conv (group_id, conv, read_seq)
		VALUES (?, ?, (SELECT COALESCE(MAX(seq), 0) FROM notes WHERE group_id=? AND conv=?))
		ON CONFLICT(group_id, conv) DO UPDATE SET read_seq = excluded.read_seq`, group, conv, group, conv)
	return err
}

// ClearNotes deletes a conversation from this computer. Copies that other
// members hold are not touched, and the deleted notes are not taken back
// when a member offers them again: those sent before nowMs by their time,
// those dated nowMs or later (an author's clock may be ahead) by their ID.
// A note written from nowMs on is stored as before: a note dated ahead
// must not close the conversation, and neither must the millisecond in
// which the user deleted it.
func (s *Store) ClearNotes(group, conv string, nowMs int64) error {
	nowMs-- // "deleted up to": everything before nowMs
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// What the new time of deleting covers need not be remembered by ID.
	if _, err := tx.Exec(`DELETE FROM note_gone WHERE group_id=? AND conv=? AND sent_ms <= ?`, group, conv, nowMs); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT OR IGNORE INTO note_gone (id, group_id, conv, sent_ms)
		SELECT id, group_id, conv, sent_ms FROM notes WHERE group_id=? AND conv=? AND sent_ms > ?`, group, conv, nowMs); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM note_gone WHERE group_id=? AND conv=? AND id NOT IN (
		SELECT id FROM note_gone WHERE group_id=? AND conv=? ORDER BY sent_ms, id LIMIT ?)`, group, conv, group, conv, noteGoneMax); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM note_delivery WHERE id IN (SELECT id FROM notes WHERE group_id=? AND conv=?)`, group, conv); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM notes WHERE group_id=? AND conv=?`, group, conv); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO note_conv (group_id, conv, cleared_ms) VALUES (?,?,?)
		ON CONFLICT(group_id, conv) DO UPDATE SET cleared_ms = excluded.cleared_ms, read_seq = 0`, group, conv, nowMs); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return s.scrub()
}

// NotesClearedMs returns the time before which the user deleted a conversation.
func (s *Store) NotesClearedMs(group, conv string) int64 {
	var ms int64
	_ = s.rd.QueryRow(`SELECT cleared_ms FROM note_conv WHERE group_id=? AND conv=?`, group, conv).Scan(&ms)
	return ms
}

// PruneOldNotes deletes notes sent before beforeMs. It reports how many went.
func (s *Store) PruneOldNotes(beforeMs int64) (int64, error) {
	res, err := s.db.Exec(`DELETE FROM notes WHERE sent_ms < ?`, beforeMs)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		if _, err := s.db.Exec(`DELETE FROM note_delivery WHERE id NOT IN (SELECT id FROM notes)`); err != nil {
			return n, err
		}
	}
	// A deleted note that old is not taken from anyone any more.
	if _, err := s.db.Exec(`DELETE FROM note_gone WHERE sent_ms < ?`, beforeMs); err != nil {
		return n, err
	}
	return n, nil
}

// PruneNotesNotIn deletes, in one transaction, every note and everything
// kept about notes of groups that are not in the given list: the groups
// this node has left. It reports how many notes went.
func (s *Store) PruneNotesNotIn(groups []string) (int64, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	cond, args := "", []any{}
	if len(groups) > 0 {
		marks := make([]string, len(groups))
		for i, g := range groups {
			marks[i] = "?"
			args = append(args, g)
		}
		cond = ` WHERE group_id NOT IN (` + strings.Join(marks, ",") + `)`
	}
	res, err := tx.Exec(`DELETE FROM notes`+cond, args...)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if _, err := tx.Exec(`DELETE FROM note_conv`+cond, args...); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`DELETE FROM note_gone`+cond, args...); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`DELETE FROM note_delivery WHERE id NOT IN (SELECT id FROM notes)`); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil || n == 0 {
		return n, err
	}
	return n, s.scrub()
}

// ResetGroupNotes removes every note of one group and everything kept
// about them, and records under key which instance of the group the (now
// empty) conversations belong to, in one step.
func (s *Store) ResetGroupNotes(group, key string, value []byte) (int64, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	res, err := tx.Exec(`DELETE FROM notes WHERE group_id=?`, group)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	if _, err := tx.Exec(`DELETE FROM note_conv WHERE group_id=?`, group); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`DELETE FROM note_gone WHERE group_id=?`, group); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`DELETE FROM note_delivery WHERE id NOT IN (SELECT id FROM notes)`); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`INSERT INTO kv (k, v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`, key, value); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil || n == 0 {
		return n, err
	}
	return n, s.scrub()
}
