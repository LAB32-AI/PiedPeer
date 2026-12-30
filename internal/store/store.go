// Package store is the node's local database (SQLite, pure Go driver).
package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"
)

type Store struct {
	db *sql.DB
	// rd answers reads that need nothing but what is committed: messages,
	// statistics, known addresses, the list of models. With one connection
	// for everything, such a read waited behind every write that was
	// running or queued; in a busy room that was most of the waiting on a
	// node (docs/PERF-REVIEW.md F2). The write-ahead log lets readers work
	// beside the one writer. Everything that is written, and every read
	// inside a transaction, stays on db; so do the reads of invites,
	// settings (kv), sharing choices and the daily quota.
	// In the simulation's mode (ManyOnOneMachine) the database file is
	// locked for one connection, and rd is db.
	rd *sql.DB
	// modelsRev counts changes to models, their names and signatures, so
	// that what is derived from them can be kept until one changes.
	modelsRev atomic.Int64
	mine      atomic.Int32 // see ownNotes

	// Activity counters wait here for up to countEvery before they are
	// written, all in one transaction (see Count).
	countMu    sync.Mutex
	counts     map[countKey]int64
	countTimer *time.Timer
	closed     bool
}

// ModelsRev changes whenever a model, a name or a signature was written.
func (s *Store) ModelsRev() int64 { return s.modelsRev.Load() }

const schema = `
CREATE TABLE IF NOT EXISTS models (
  id TEXT PRIMARY KEY,
  manifest BLOB NOT NULL,
  complete INTEGER NOT NULL DEFAULT 0,
  serve INTEGER NOT NULL DEFAULT 0,
  seed INTEGER NOT NULL DEFAULT 1,
  pinned INTEGER NOT NULL DEFAULT 0,
  added_unix INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS aliases (
  alias TEXT PRIMARY KEY,
  model_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS signatures (
  model_id TEXT NOT NULL,
  signer TEXT NOT NULL,
  sig BLOB NOT NULL,
  PRIMARY KEY (model_id, signer)
);
CREATE TABLE IF NOT EXISTS kv (
  k TEXT PRIMARY KEY,
  v BLOB NOT NULL
);
CREATE TABLE IF NOT EXISTS invites (
  id TEXT PRIMARY KEY,
  expires_unix INTEGER NOT NULL,
  max_uses INTEGER NOT NULL,
  uses INTEGER NOT NULL DEFAULT 0,
  revoked INTEGER NOT NULL DEFAULT 0,
  group_id TEXT NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS peers (
  peer_id TEXT PRIMARY KEY,
  addrs TEXT NOT NULL,
  last_seen_unix INTEGER NOT NULL
);
-- Pairwise accounting: what each peer took from us and gave to us, per day (UTC).
CREATE TABLE IF NOT EXISTS usage (
  peer_id TEXT NOT NULL,
  day TEXT NOT NULL,
  served_requests INTEGER NOT NULL DEFAULT 0,
  served_tokens INTEGER NOT NULL DEFAULT 0,
  used_requests INTEGER NOT NULL DEFAULT 0,
  used_tokens INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (peer_id, day)
);
-- Whole-node activity counters per day (UTC). Numbers only: no peer, no content.
CREATE TABLE IF NOT EXISTS counters (
  day TEXT NOT NULL,
  k TEXT NOT NULL,
  n INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (day, k)
);
`

// ManyOnOneMachine changes how databases opened from now on use the disk.
// Only the simulation of a large group sets it: it runs up to a thousand
// nodes, each with its own database, in one process on one disk. As a node
// normally runs (every commit waits for the disk, and every query takes
// file locks so that another process could read the database) those nodes
// mostly wait for each other inside the operating system, which says
// nothing about a group whose members each have their own computer. With
// this set a commit does not wait for the disk and the database is locked
// once, for the process.
var ManyOnOneMachine bool

// privateFiles creates the database file if it is missing, and closes it
// and its two write-ahead files to other users of the computer. SQLite
// gives the write-ahead files the mode of the database file, and would
// create that one with mode 0644.
func privateFiles(db string) error {
	f, err := os.OpenFile(db, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	f.Close()
	for _, p := range []string{db, db + "-wal", db + "-shm"} {
		if st, err := os.Stat(p); err == nil && st.Mode().Perm()&0o077 != 0 {
			if err := os.Chmod(p, 0o600); err != nil {
				return err
			}
		}
	}
	return nil
}

func Open(dataDir string) (*Store, error) {
	if err := privateFiles(filepath.Join(dataDir, "node.db")); err != nil {
		return nil, fmt.Errorf("store: %w", err)
	}
	dsn := "file:" + filepath.Join(dataDir, "node.db") + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)"
	if ManyOnOneMachine {
		// The locking mode comes first: it decides how the journal is opened.
		dsn = "file:" + filepath.Join(dataDir, "node.db") + "?_pragma=locking_mode(EXCLUSIVE)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"
	}
	// The write-ahead log keeps the size of the largest burst of writes
	// for ever unless it is told a limit. In a group of 1,000 a node stores
	// a roster of 150 kB for every change of the group: the simulation's
	// 1,000 nodes filled a disk with such logs (2026-12-26).
	dsn += "&_pragma=journal_size_limit(4194304)"
	// A deleted row is overwritten with zeros in the database file, not
	// only marked as free: what the user is told was deleted (addresses of
	// former members, messages) cannot be read from the file later. The
	// write-ahead log still holds earlier copies: see scrub.
	dsn += "&_pragma=secure_delete(ON)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // one writer; keeps SQLite locking simple
	if _, err := db.Exec(schema + notesSchema + groupsSchema); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: %w", err)
	}
	s := &Store{db: db, rd: db}
	if err := s.migrateColumns(); err != nil {
		db.Close()
		return nil, fmt.Errorf("store: %w", err)
	}
	if !ManyOnOneMachine {
		// Opened after the schema is in place. query_only: a statement
		// that writes fails on these connections.
		rd, err := sql.Open("sqlite", "file:"+filepath.Join(dataDir, "node.db")+"?_pragma=busy_timeout(5000)&_pragma=query_only(1)")
		if err != nil {
			db.Close()
			return nil, err
		}
		rd.SetMaxOpenConns(readers)
		rd.SetMaxIdleConns(readers)
		if err := rd.Ping(); err != nil {
			rd.Close()
			db.Close()
			return nil, fmt.Errorf("store: %w", err)
		}
		s.rd = rd
	}
	return s, nil
}

// scrub moves the write-ahead log into the database file and empties it.
// It is called after a delete of something the user is told is gone from
// this computer: with secure_delete the rows are zeros in the database
// file, but the log keeps the pages as they were before until it is
// started again. It is not called after every write: a checkpoint forces
// the database file to disk. A reader that is at work at that moment
// keeps the log from being emptied; the next scrub, or the close of the
// database, does it then.
func (s *Store) scrub() error {
	var busy, logged, moved int
	return s.db.QueryRow(`PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logged, &moved)
}

// readers is how many connections answer reads at the same time.
const readers = 4

func (s *Store) Close() error {
	s.countMu.Lock()
	s.closed = true
	if s.countTimer != nil {
		s.countTimer.Stop()
	}
	s.countMu.Unlock()
	_ = s.FlushCounts()
	if s.rd != s.db {
		s.rd.Close()
	}
	return s.db.Close()
}

// ---------- models ----------

type Model struct {
	ID       string
	Manifest []byte
	Complete bool
	Serve    bool
	Seed     bool
	Pinned   bool
	Added    time.Time
}

func (s *Store) PutModel(m Model) error {
	defer s.modelsRev.Add(1)
	_, err := s.db.Exec(`INSERT INTO models (id, manifest, complete, serve, seed, pinned, added_unix)
		VALUES (?,?,?,?,?,?,?)
		ON CONFLICT(id) DO UPDATE SET complete=excluded.complete`,
		m.ID, m.Manifest, m.Complete, m.Serve, m.Seed, m.Pinned, time.Now().Unix())
	return err
}

func (s *Store) SetModelFlag(id, flag string, v bool) error {
	switch flag {
	case "complete", "serve", "seed", "pinned":
	default:
		return fmt.Errorf("store: unknown flag %q", flag)
	}
	defer s.modelsRev.Add(1)
	res, err := s.db.Exec(`UPDATE models SET `+flag+`=? WHERE id=?`, v, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

var ErrNotFound = errors.New("not found")

func (s *Store) GetModel(id string) (*Model, error) {
	ms, err := s.queryModels(`WHERE id=?`, id)
	if err != nil {
		return nil, err
	}
	if len(ms) == 0 {
		return nil, ErrNotFound
	}
	return &ms[0], nil
}

func (s *Store) ListModels() ([]Model, error) {
	return s.queryModels(`ORDER BY added_unix`)
}

func (s *Store) queryModels(where string, args ...any) ([]Model, error) {
	rows, err := s.rd.Query(`SELECT id, manifest, complete, serve, seed, pinned, added_unix FROM models `+where, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Model
	for rows.Next() {
		var m Model
		var added int64
		if err := rows.Scan(&m.ID, &m.Manifest, &m.Complete, &m.Serve, &m.Seed, &m.Pinned, &added); err != nil {
			return nil, err
		}
		m.Added = time.Unix(added, 0)
		out = append(out, m)
	}
	return out, rows.Err()
}

// DeleteModel removes a model's record and everything that refers to it:
// its names, its signatures and what each group may do with it.
func (s *Store) DeleteModel(id string) error {
	defer s.modelsRev.Add(1)
	_, err := s.db.Exec(`DELETE FROM models WHERE id=?; DELETE FROM aliases WHERE model_id=?; DELETE FROM signatures WHERE model_id=?;
		DELETE FROM group_models WHERE model_id=?`, id, id, id, id)
	return err
}

// SetAlias points a friendly name at a ModelID. It refuses to silently move
// an alias that already points to a different model.
func (s *Store) SetAlias(alias, modelID string, force bool) error {
	alias = strings.TrimSpace(alias)
	if alias == "" || len(alias) > 200 {
		return errors.New("store: bad alias")
	}
	var cur string
	err := s.db.QueryRow(`SELECT model_id FROM aliases WHERE alias=?`, alias).Scan(&cur)
	if err == nil && cur != modelID && !force {
		return fmt.Errorf("alias %q already points to model %.12s; refusing to move it silently", alias, cur)
	}
	defer s.modelsRev.Add(1)
	_, err = s.db.Exec(`INSERT INTO aliases (alias, model_id) VALUES (?,?) ON CONFLICT(alias) DO UPDATE SET model_id=excluded.model_id`, alias, modelID)
	return err
}

func (s *Store) ResolveAlias(alias string) (string, error) {
	var id string
	err := s.rd.QueryRow(`SELECT model_id FROM aliases WHERE alias=?`, alias).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrNotFound
	}
	return id, err
}

func (s *Store) AliasesOf(modelID string) ([]string, error) {
	rows, err := s.rd.Query(`SELECT alias FROM aliases WHERE model_id=? ORDER BY alias`, modelID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

type Sig struct {
	Signer string
	Sig    []byte
}

func (s *Store) PutSignature(modelID, signer string, sig []byte) error {
	defer s.modelsRev.Add(1)
	_, err := s.db.Exec(`INSERT OR REPLACE INTO signatures (model_id, signer, sig) VALUES (?,?,?)`, modelID, signer, sig)
	return err
}

// DeleteSignature removes one signer's signature of a model.
func (s *Store) DeleteSignature(modelID, signer string) error {
	defer s.modelsRev.Add(1)
	_, err := s.db.Exec(`DELETE FROM signatures WHERE model_id=? AND signer=?`, modelID, signer)
	return err
}

func (s *Store) Signatures(modelID string) ([]Sig, error) {
	rows, err := s.rd.Query(`SELECT signer, sig FROM signatures WHERE model_id=? ORDER BY signer`, modelID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Sig
	for rows.Next() {
		var g Sig
		if err := rows.Scan(&g.Signer, &g.Sig); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// ---------- key/value ----------

func (s *Store) PutKV(k string, v []byte) error {
	_, err := s.db.Exec(`INSERT INTO kv (k, v) VALUES (?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`, k, v)
	return err
}

func (s *Store) GetKV(k string) ([]byte, error) {
	var v []byte
	err := s.db.QueryRow(`SELECT v FROM kv WHERE k=?`, k).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return v, err
}

func (s *Store) DeleteKV(k string) error {
	_, err := s.db.Exec(`DELETE FROM kv WHERE k=?`, k)
	return err
}

// ---------- invites ----------

type Invite struct {
	ID      string
	Expires time.Time
	MaxUses int
	Uses    int
	Revoked bool
}

func (s *Store) PutInvite(groupID, id string, expires time.Time, maxUses int) error {
	_, err := s.db.Exec(`INSERT INTO invites (id, expires_unix, max_uses, group_id) VALUES (?,?,?,?)`, id, expires.Unix(), maxUses, groupID)
	return err
}

// UseInvite atomically consumes one use of an invite of the given group. It
// fails if the invite is unknown, of another group, revoked, expired or
// used up.
func (s *Store) UseInvite(groupID, id string, now time.Time) error {
	res, err := s.db.Exec(`UPDATE invites SET uses=uses+1
		WHERE id=? AND group_id=? AND revoked=0 AND uses<max_uses AND expires_unix>?`, id, groupID, now.Unix())
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return errors.New("invite is unknown, revoked, expired or used up")
	}
	return nil
}

// UnuseInvite gives back a use that UseInvite counted, for a join that
// then failed before the member was in the roster.
func (s *Store) UnuseInvite(groupID, id string) error {
	_, err := s.db.Exec(`UPDATE invites SET uses=uses-1 WHERE id=? AND group_id=? AND uses>0`, id, groupID)
	return err
}

func (s *Store) RevokeInvite(groupID, id string) error {
	res, err := s.db.Exec(`UPDATE invites SET revoked=1 WHERE id=? AND group_id=?`, id, groupID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (s *Store) ListInvites(groupID string) ([]Invite, error) {
	rows, err := s.db.Query(`SELECT id, expires_unix, max_uses, uses, revoked FROM invites WHERE group_id=? ORDER BY expires_unix`, groupID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Invite
	for rows.Next() {
		var i Invite
		var exp int64
		if err := rows.Scan(&i.ID, &exp, &i.MaxUses, &i.Uses, &i.Revoked); err != nil {
			return nil, err
		}
		i.Expires = time.Unix(exp, 0)
		out = append(out, i)
	}
	return out, rows.Err()
}

// OpenInvites counts invites of a group that could still be used.
func (s *Store) OpenInvites(groupID string, now time.Time) (int, error) {
	var n int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM invites WHERE group_id=? AND revoked=0 AND uses<max_uses AND expires_unix>?`, groupID, now.Unix()).Scan(&n)
	return n, err
}

// ---------- peers ----------

func (s *Store) PutPeerAddrs(peerID string, addrs []string) error {
	b, _ := json.Marshal(addrs)
	_, err := s.db.Exec(`INSERT INTO peers (peer_id, addrs, last_seen_unix) VALUES (?,?,?)
		ON CONFLICT(peer_id) DO UPDATE SET addrs=excluded.addrs, last_seen_unix=excluded.last_seen_unix`,
		peerID, string(b), time.Now().Unix())
	return err
}

// PeerIDs returns the ID of every peer whose addresses are stored.
func (s *Store) PeerIDs() ([]string, error) {
	rows, err := s.rd.Query(`SELECT peer_id FROM peers`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// DeletePeers forgets the stored addresses of the given peers.
func (s *Store) DeletePeers(peerIDs []string) error {
	if len(peerIDs) == 0 {
		return nil
	}
	// One parameter for the whole list: the number of IDs has no bound
	// that fits SQLite's limit of parameters.
	b, _ := json.Marshal(peerIDs)
	res, err := s.db.Exec(`DELETE FROM peers WHERE peer_id IN (SELECT value FROM json_each(?))`, string(b))
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil
	}
	return s.scrub()
}

func (s *Store) PeerAddrs(peerID string) ([]string, error) {
	var raw string
	err := s.rd.QueryRow(`SELECT addrs FROM peers WHERE peer_id=?`, peerID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	_ = json.Unmarshal([]byte(raw), &out)
	return out, nil
}

// ---------- usage ----------

func day(t time.Time) string { return t.UTC().Format("2006-01-02") }

// AddServed records work we did for a member of a group.
func (s *Store) AddServed(groupID, peerID string, requests, tokens int64) error {
	_, err := s.db.Exec(`INSERT INTO gusage (group_id, peer_id, day, served_requests, served_tokens) VALUES (?,?,?,?,?)
		ON CONFLICT(group_id, peer_id, day) DO UPDATE SET served_requests=served_requests+excluded.served_requests,
		served_tokens=served_tokens+excluded.served_tokens`, groupID, peerID, day(time.Now()), requests, tokens)
	return err
}

// AddUsed records work a member of a group did for us.
func (s *Store) AddUsed(groupID, peerID string, requests, tokens int64) error {
	_, err := s.db.Exec(`INSERT INTO gusage (group_id, peer_id, day, used_requests, used_tokens) VALUES (?,?,?,?,?)
		ON CONFLICT(group_id, peer_id, day) DO UPDATE SET used_requests=used_requests+excluded.used_requests,
		used_tokens=used_tokens+excluded.used_tokens`, groupID, peerID, day(time.Now()), requests, tokens)
	return err
}

// ServedTokensToday returns how many tokens we generated today (UTC) for a
// peer as a member of one group.
func (s *Store) ServedTokensToday(groupID, peerID string) (int64, error) {
	var n int64
	err := s.db.QueryRow(`SELECT served_tokens FROM gusage WHERE group_id=? AND peer_id=? AND day=?`, groupID, peerID, day(time.Now())).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return n, err
}

// MaxCounter is the largest value a counter can reach; additions stop there.
// It is also the largest whole number a web page can show exactly.
const MaxCounter = int64(1) << 53

// countEvery is how long an addition to the activity counters may wait in
// memory. Serving one piece of a model made two transactions for these
// statistics alone, a request three (docs/PERF-REVIEW.md F8); each waits
// for the disk on a node that runs normally. They are numbers for the
// owner's page: after a crash the last seconds of them are missing. Quotas
// do not use them (AddServed writes at once).
const countEvery = 2 * time.Second

// maxPendingCounts bounds the additions kept in memory; one more is written
// at once with all the others. The names of counters are the node's own and
// groups are at most 16, so this is far away.
const maxPendingCounts = 4096

type countKey struct {
	day, group, k string
	node          bool // the whole node's counter, not a group's
}

// Count adds to today's activity counters (UTC day). Negative additions are
// ignored and a counter stops at MaxCounter instead of overflowing. The
// addition is written within countEvery, at the next read of the counters,
// or when the database is closed.
func (s *Store) Count(add map[string]int64) error {
	return s.countLater("", true, add)
}

func (s *Store) countLater(groupID string, node bool, add map[string]int64) error {
	d := day(time.Now())
	s.countMu.Lock()
	if s.counts == nil {
		s.counts = map[countKey]int64{}
	}
	for k, n := range add {
		if n <= 0 {
			continue
		}
		key := countKey{day: d, group: groupID, k: k, node: node}
		if have := s.counts[key]; n > MaxCounter-have {
			s.counts[key] = MaxCounter
		} else {
			s.counts[key] = have + n
		}
	}
	full := len(s.counts) > maxPendingCounts
	if !full && len(s.counts) > 0 && s.countTimer == nil && !s.closed {
		s.countTimer = time.AfterFunc(countEvery, func() { _ = s.FlushCounts() })
	}
	closed := s.closed
	s.countMu.Unlock()
	if full || closed {
		return s.FlushCounts()
	}
	return nil
}

// FlushCounts writes the additions that wait in memory, in one transaction.
// If it fails they are put back and written with the next ones.
func (s *Store) FlushCounts() error {
	s.countMu.Lock()
	pending := s.counts
	s.counts = nil
	if s.countTimer != nil {
		s.countTimer.Stop()
		s.countTimer = nil
	}
	s.countMu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	err := s.writeCounts(pending)
	if err != nil {
		s.countMu.Lock()
		if s.counts == nil {
			s.counts = map[countKey]int64{}
		}
		for key, n := range pending {
			if have := s.counts[key]; n > MaxCounter-have {
				s.counts[key] = MaxCounter
			} else {
				s.counts[key] = have + n
			}
		}
		if s.countTimer == nil && !s.closed && len(s.counts) <= maxPendingCounts {
			s.countTimer = time.AfterFunc(countEvery, func() { _ = s.FlushCounts() })
		}
		s.countMu.Unlock()
	}
	return err
}

func (s *Store) writeCounts(pending map[countKey]int64) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for key, n := range pending {
		if key.node {
			_, err = tx.Exec(`INSERT INTO counters (day, k, n) VALUES (?,?,?)
				ON CONFLICT(day, k) DO UPDATE SET n = CASE WHEN n > ? - excluded.n THEN ? ELSE n + excluded.n END`,
				key.day, key.k, n, MaxCounter, MaxCounter)
		} else {
			_, err = tx.Exec(`INSERT INTO gcounters (day, group_id, k, n) VALUES (?,?,?,?)
				ON CONFLICT(day, group_id, k) DO UPDATE SET n = CASE WHEN n > ? - excluded.n THEN ? ELSE n + excluded.n END`,
				key.day, key.group, key.k, n, MaxCounter, MaxCounter)
		}
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

// CountersSince returns the counters of each day from the given time on,
// keyed by day ("2006-01-02", UTC) and then by counter name.
func (s *Store) CountersSince(from time.Time) (map[string]map[string]int64, error) {
	_ = s.FlushCounts()
	rows, err := s.rd.Query(`SELECT day, k, n FROM counters WHERE day >= ? ORDER BY day`, day(from))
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

// CounterTotals returns the all-time sum of each counter, at most MaxCounter.
func (s *Store) CounterTotals() (map[string]int64, error) {
	_ = s.FlushCounts()
	// TOTAL sums as a real number, so a very large sum cannot fail the query.
	rows, err := s.rd.Query(`SELECT k, TOTAL(MAX(n, 0)) FROM counters GROUP BY k`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var k string
		var f float64
		if err := rows.Scan(&k, &f); err != nil {
			return nil, err
		}
		if f > float64(MaxCounter) {
			f = float64(MaxCounter)
		}
		out[k] = int64(f)
	}
	return out, rows.Err()
}

type Usage struct {
	Group          string `json:"group"`
	PeerID         string `json:"peer_id"`
	ServedRequests int64  `json:"served_requests"`
	ServedTokens   int64  `json:"served_tokens"`
	UsedRequests   int64  `json:"used_requests"`
	UsedTokens     int64  `json:"used_tokens"`
}

// UsageTotals returns all-time totals per group and peer.
func (s *Store) UsageTotals() ([]Usage, error) {
	rows, err := s.rd.Query(`SELECT group_id, peer_id, SUM(served_requests), SUM(served_tokens), SUM(used_requests), SUM(used_tokens)
		FROM gusage GROUP BY group_id, peer_id ORDER BY group_id, peer_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Usage
	for rows.Next() {
		var u Usage
		if err := rows.Scan(&u.Group, &u.PeerID, &u.ServedRequests, &u.ServedTokens, &u.UsedRequests, &u.UsedTokens); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}
