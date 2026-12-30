package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

// A node can be in several groups. Everything kept about one group carries
// its group ID: key/value entries under GroupKey, and a group_id column in
// invites, gusage, gcounters, group_models and the notes tables.
const groupsSchema = `
-- What each member of each group took from us and gave to us, per day (UTC).
CREATE TABLE IF NOT EXISTS gusage (
  group_id TEXT NOT NULL,
  peer_id TEXT NOT NULL,
  day TEXT NOT NULL,
  served_requests INTEGER NOT NULL DEFAULT 0,
  served_tokens INTEGER NOT NULL DEFAULT 0,
  used_requests INTEGER NOT NULL DEFAULT 0,
  used_tokens INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (group_id, peer_id, day)
);
-- Activity counters per group and day. The whole-node sums stay in counters.
CREATE TABLE IF NOT EXISTS gcounters (
  day TEXT NOT NULL,
  group_id TEXT NOT NULL,
  k TEXT NOT NULL,
  n INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (day, group_id, k)
);
-- Which models a group may use (inference) and download, when the group is
-- not set to share everything.
CREATE TABLE IF NOT EXISTS group_models (
  group_id TEXT NOT NULL,
  model_id TEXT NOT NULL,
  use INTEGER NOT NULL DEFAULT 0,
  download INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (group_id, model_id)
);
`

const (
	kvGroupsIndex  = "groups.index"
	kvGroupsSchema = "groups.schema"
	// LeftGroup is the group ID under which the counters of groups this node
	// is no longer in are kept together.
	LeftGroup = "left"
)

// GroupKey is the key/value name of one entry of one group.
func GroupKey(groupID, name string) string { return "group/" + groupID + "/" + name }

// Legacy single-group keys, read once by MigrateLegacyGroup.
const (
	LegacyRosterKey = "group.roster"
	legacyRemoved   = "group.removed"
	legacyInvites   = "group.member_invites"
	legacyMaxVer    = "group.max_version"
	legacyNotes     = "notes.group"
)

func (s *Store) migrateColumns() error {
	var n int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('invites') WHERE name='group_id'`).Scan(&n); err != nil {
		return err
	}
	if n == 0 {
		if _, err := s.db.Exec(`ALTER TABLE invites ADD COLUMN group_id TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	// Messages got a kind and a subject (group events, questions to a
	// model, shared chats); notes stored before are written messages.
	for col, def := range map[string]string{"kind": "INTEGER NOT NULL DEFAULT 0", "about": "TEXT NOT NULL DEFAULT ''"} {
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info('notes') WHERE name=?`, col).Scan(&n); err != nil {
			return err
		}
		if n == 0 {
			if _, err := s.db.Exec(`ALTER TABLE notes ADD COLUMN ` + col + ` ` + def); err != nil {
				return err
			}
		}
	}
	return nil
}

// GroupsMigrated reports whether this database already keeps groups the new
// way (several groups, each under its own ID).
func (s *Store) GroupsMigrated() bool {
	v, err := s.GetKV(kvGroupsSchema)
	return err == nil && string(v) == "2"
}

// Backup writes a consistent copy of the database to path, which must not
// exist yet.
func (s *Store) Backup(path string) error {
	// The copy is made into an empty file that only the user can read:
	// SQLite would create it with mode 0644. A file that exists is left
	// to SQLite, which refuses it unless it is empty.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	made := err == nil
	if made {
		f.Close()
	} else if err := os.Chmod(path, 0o600); err != nil {
		return err
	}
	if _, err := s.db.Exec(`VACUUM INTO ?`, path); err != nil {
		if made {
			os.Remove(path) // an empty file would look like a finished copy
		}
		return err
	}
	return nil
}

// MigrateLegacyGroup moves a database written by a single-group build to
// the several-groups layout, in one transaction. groupID is the ID of the
// group the node was in, or "" if it was in none. shareAll is the settings
// value stored for that group so that it keeps sharing every model.
// Counters that belong to members are copied to the group: only one group
// existed, so all of them are its.
func (s *Store) MigrateLegacyGroup(groupID string, groupKeys []string, settings []byte) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var done []byte
	if err := tx.QueryRow(`SELECT v FROM kv WHERE k=?`, kvGroupsSchema).Scan(&done); err == nil && string(done) == "2" {
		return nil
	}
	put := `INSERT INTO kv (k, v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`
	if groupID != "" {
		for old, name := range map[string]string{LegacyRosterKey: "roster", legacyRemoved: "removed", legacyInvites: "member_invites", legacyMaxVer: "max_version"} {
			if _, err := tx.Exec(`INSERT INTO kv (k, v) SELECT ?, v FROM kv WHERE k=? ON CONFLICT(k) DO UPDATE SET v=excluded.v`, GroupKey(groupID, name), old); err != nil {
				return err
			}
		}
		// The notes marker was "<group id>/<created ms>"; per group it is the created time alone.
		var marker []byte
		if err := tx.QueryRow(`SELECT v FROM kv WHERE k=?`, legacyNotes).Scan(&marker); err == nil {
			if rest, ok := strings.CutPrefix(string(marker), groupID+"/"); ok {
				if _, err := tx.Exec(put, GroupKey(groupID, "notes"), []byte(rest)); err != nil {
					return err
				}
			}
		}
		if settings != nil {
			if _, err := tx.Exec(put, GroupKey(groupID, "settings"), settings); err != nil {
				return err
			}
		}
		idx, _ := json.Marshal([]string{groupID})
		if _, err := tx.Exec(put, kvGroupsIndex, idx); err != nil {
			return err
		}
		if _, err := tx.Exec(`UPDATE invites SET group_id=? WHERE group_id=''`, groupID); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT OR IGNORE INTO gusage (group_id, peer_id, day, served_requests, served_tokens, used_requests, used_tokens)
			SELECT ?, peer_id, day, served_requests, served_tokens, used_requests, used_tokens FROM usage`, groupID); err != nil {
			return err
		}
		args := []any{groupID}
		marks := make([]string, len(groupKeys))
		for i, k := range groupKeys {
			marks[i] = "?"
			args = append(args, k)
		}
		if len(groupKeys) > 0 {
			if _, err := tx.Exec(`INSERT OR IGNORE INTO gcounters (day, group_id, k, n) SELECT day, ?, k, n FROM counters WHERE k IN (`+strings.Join(marks, ",")+`)`, args...); err != nil {
				return err
			}
		}
	} else {
		// No group: invites of an earlier group are dead already; make sure.
		if _, err := tx.Exec(`UPDATE invites SET revoked=1 WHERE group_id=''`); err != nil {
			return err
		}
	}
	for _, q := range []string{`DELETE FROM usage`} {
		if _, err := tx.Exec(q); err != nil {
			return err
		}
	}
	for _, k := range []string{LegacyRosterKey, legacyRemoved, legacyInvites, legacyNotes} {
		if _, err := tx.Exec(`DELETE FROM kv WHERE k=?`, k); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(put, kvGroupsSchema, []byte("2")); err != nil {
		return err
	}
	return tx.Commit()
}

// GroupIDs returns the IDs of the groups this node is in, in the order they
// were added.
func (s *Store) GroupIDs() ([]string, error) {
	raw, err := s.GetKV(kvGroupsIndex)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ids []string
	if err := json.Unmarshal(raw, &ids); err != nil {
		return nil, fmt.Errorf("store: group index is corrupt: %w", err)
	}
	return ids, nil
}

// PutGroup stores a group's roster and adds the group to the index if it is
// new, in one transaction.
func (s *Store) PutGroup(groupID string, roster []byte) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	put := `INSERT INTO kv (k, v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`
	if _, err := tx.Exec(put, GroupKey(groupID, "roster"), roster); err != nil {
		return err
	}
	var ids []string
	var raw []byte
	if err := tx.QueryRow(`SELECT v FROM kv WHERE k=?`, kvGroupsIndex).Scan(&raw); err == nil {
		if err := json.Unmarshal(raw, &ids); err != nil {
			return fmt.Errorf("store: group index is corrupt: %w", err)
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	found := false
	for _, id := range ids {
		found = found || id == groupID
	}
	if !found {
		raw, _ = json.Marshal(append(ids, groupID))
		if _, err := tx.Exec(put, kvGroupsIndex, raw); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeleteGroup removes everything kept about a group except its notes (which
// have their own purge) in one transaction: roster and other entries,
// invites, which models it may use and per-member usage. Its counters are
// folded into LeftGroup. keep lists entry names that survive (the highest
// roster version an owner signed must).
func (s *Store) DeleteGroup(groupID string, keep ...string) error {
	if groupID == "" || groupID == LeftGroup {
		return errors.New("store: bad group id")
	}
	_ = s.FlushCounts() // the group's counters that still wait in memory move with the others
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var ids, out []string
	var raw []byte
	if err := tx.QueryRow(`SELECT v FROM kv WHERE k=?`, kvGroupsIndex).Scan(&raw); err == nil {
		_ = json.Unmarshal(raw, &ids)
	}
	for _, id := range ids {
		if id != groupID {
			out = append(out, id)
		}
	}
	raw, _ = json.Marshal(out)
	if _, err := tx.Exec(`INSERT INTO kv (k, v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`, kvGroupsIndex, raw); err != nil {
		return err
	}
	prefix := GroupKey(groupID, "")
	q := `DELETE FROM kv WHERE substr(k, 1, ?) = ?`
	args := []any{len(prefix), prefix}
	for _, name := range keep {
		q += ` AND k <> ?`
		args = append(args, GroupKey(groupID, name))
	}
	if _, err := tx.Exec(q, args...); err != nil {
		return err
	}
	for _, q := range []string{`DELETE FROM invites WHERE group_id=?`, `DELETE FROM group_models WHERE group_id=?`, `DELETE FROM gusage WHERE group_id=?`} {
		if _, err := tx.Exec(q, groupID); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(`INSERT INTO gcounters (day, group_id, k, n) SELECT day, ?, k, n FROM gcounters WHERE group_id=?
		ON CONFLICT(day, group_id, k) DO UPDATE SET n = CASE WHEN n > ? - excluded.n THEN ? ELSE n + excluded.n END`,
		LeftGroup, groupID, MaxCounter, MaxCounter); err != nil {
		return err
	}
	if _, err := tx.Exec(`DELETE FROM gcounters WHERE group_id=?`, groupID); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return s.scrub()
}

// ---------- which models a group may use ----------

type GroupModel struct {
	ModelID  string
	Use      bool
	Download bool
}

func (s *Store) SetGroupModel(groupID, modelID string, use, download bool) error {
	_, err := s.db.Exec(`INSERT INTO group_models (group_id, model_id, use, download) VALUES (?,?,?,?)
		ON CONFLICT(group_id, model_id) DO UPDATE SET use=excluded.use, download=excluded.download`, groupID, modelID, use, download)
	return err
}

func (s *Store) GroupModels(groupID string) (map[string]GroupModel, error) {
	rows, err := s.db.Query(`SELECT model_id, use, download FROM group_models WHERE group_id=?`, groupID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]GroupModel{}
	for rows.Next() {
		var m GroupModel
		if err := rows.Scan(&m.ModelID, &m.Use, &m.Download); err != nil {
			return nil, err
		}
		out[m.ModelID] = m
	}
	return out, rows.Err()
}

// ---------- counters per group ----------

// CountGroup adds to today's counters of one group (UTC day), with the same
// rules as Count.
func (s *Store) CountGroup(groupID string, add map[string]int64) error {
	return s.countLater(groupID, false, add)
}

// GroupCountersSince returns one group's counters of each day from the
// given time on, keyed by day and then by counter name.
func (s *Store) GroupCountersSince(groupID string, from time.Time) (map[string]map[string]int64, error) {
	_ = s.FlushCounts()
	rows, err := s.rd.Query(`SELECT day, k, n FROM gcounters WHERE group_id=? AND day >= ? ORDER BY day`, groupID, day(from))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]int64{}
	for rows.Next() {
		var d, k string
		var n int64
		if err := rows.Scan(&d, &k, &n); err != nil {
			return nil, err
		}
		if out[d] == nil {
			out[d] = map[string]int64{}
		}
		out[d][k] = n
	}
	return out, rows.Err()
}

// GroupCounterTotals returns the all-time sum of each counter per group.
func (s *Store) GroupCounterTotals() (map[string]map[string]int64, error) {
	_ = s.FlushCounts()
	rows, err := s.rd.Query(`SELECT group_id, k, TOTAL(MAX(n, 0)) FROM gcounters GROUP BY group_id, k`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]map[string]int64{}
	for rows.Next() {
		var g, k string
		var f float64
		if err := rows.Scan(&g, &k, &f); err != nil {
			return nil, err
		}
		if f > float64(MaxCounter) {
			f = float64(MaxCounter)
		}
		if out[g] == nil {
			out[g] = map[string]int64{}
		}
		out[g][k] = int64(f)
	}
	return out, rows.Err()
}
