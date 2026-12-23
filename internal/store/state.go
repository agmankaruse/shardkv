// Package store implements a replicated transaction journal and independent MVCC shards.
package store

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"sort"
	"sync"

	"github.com/hashicorp/raft"
)

type Write struct {
	Key        string  `json:"key"`
	Value      *string `json:"value,omitempty"`
	Delete     bool    `json:"delete,omitempty"`
	IfRevision *uint64 `json:"if_revision,omitempty"`
}

type Request struct {
	ID     string  `json:"id"`
	Writes []Write `json:"writes"`
}

func (r Request) validate() error {
	if len(r.ID) == 0 || len(r.ID) > 128 || len(r.Writes) == 0 || len(r.Writes) > 128 {
		return errors.New("provide a 1-128 byte id and 1-128 writes")
	}
	seen := make(map[string]bool)
	for _, w := range r.Writes {
		if len(w.Key) == 0 || len(w.Key) > 512 || seen[w.Key] {
			return errors.New("keys must be distinct and 1-512 bytes long")
		}
		if (w.Value != nil) == w.Delete {
			return errors.New("each write requires a string value or delete:true")
		}
		seen[w.Key] = true
	}
	return nil
}

func (r Request) digest() [32]byte {
	b, _ := json.Marshal(r.Writes)
	return sha256.Sum256(b)
}

// Data groups are numbered 1..N. Group 0 is the transaction journal.
func Shard(key string, count int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return 1 + int(h.Sum32()%uint32(count))
}

type Record struct {
	Revision uint64  `json:"revision"`
	Value    *string `json:"value"` // nil denotes a tombstone
}

type Result struct {
	ID       string `json:"id"`
	Status   string `json:"status"`
	Revision uint64 `json:"revision,omitempty"`
	Conflict string `json:"conflict,omitempty"`
}

type receipt struct {
	Digest [32]byte
	Result Result
}

// A single outstanding transaction gives every shard the same write order.
// Its writes remain in the journal through both phases, including on restart.
type transaction struct {
	ID       string
	Sequence uint64
	Digest   [32]byte
	Batches  map[int][]Write
	Decision string // empty until a vote from every participant has been observed
	Conflict string
}

type journal struct {
	Next, Published uint64
	Required        []uint64 // per-shard application fence for the published snapshot
	Current         *transaction
	Completed       map[string]receipt
}

type vote struct {
	Sequence uint64
	Writes   []Write
	Conflict string
}

type partition struct {
	Finalized uint64
	Prepared  *vote
	History   map[string][]Record
}

type state struct {
	Journal *journal   `json:",omitempty"`
	Shard   *partition `json:",omitempty"`
}

type machine struct {
	mu sync.RWMutex
	state
	notify func()
}

func newMachine(id, count int, notify func()) *machine {
	m := &machine{notify: notify}
	if id == 0 {
		m.Journal = &journal{Required: make([]uint64, count+1), Completed: make(map[string]receipt)}
	} else {
		m.Shard = &partition{History: make(map[string][]Record)}
	}
	return m
}

const (
	begin   = "begin"
	decide  = "decide"
	publish = "publish"
	prepare = "prepare"
	commit  = "commit"
	abort   = "abort"
)

type command struct {
	Op       string
	Sequence uint64   `json:",omitempty"`
	Request  *Request `json:",omitempty"`
	Writes   []Write  `json:",omitempty"`
	Conflict string   `json:",omitempty"`
}

func (m *machine) Apply(l *raft.Log) any {
	var c command
	if err := json.Unmarshal(l.Data, &c); err != nil {
		panic(fmt.Errorf("corrupt raft command: %w", err))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	defer m.notify()
	if m.Journal != nil {
		return m.Journal.apply(c)
	}
	m.Shard.apply(c)
	return ""
}

func (j *journal) apply(c command) string {
	if c.Op == begin {
		r := c.Request
		if _, ok := j.Completed[r.ID]; ok {
			return "known"
		}
		if j.Current != nil {
			return "busy"
		}
		j.Next++
		t := &transaction{ID: r.ID, Sequence: j.Next, Digest: r.digest(), Batches: make(map[int][]Write)}
		for _, w := range r.Writes {
			g := Shard(w.Key, len(j.Required)-1)
			t.Batches[g] = append(t.Batches[g], w)
		}
		j.Current = t
		return "started"
	}
	t := j.Current
	if t == nil || t.Sequence != c.Sequence {
		return "stale"
	}
	switch c.Op {
	case decide:
		if t.Decision != "" {
			return "known"
		}
		t.Decision = commit
		if c.Conflict != "" {
			t.Decision = abort
			t.Conflict = c.Conflict
		}
	case publish:
		if t.Decision == "" {
			return "undecided"
		}
		r := Result{ID: t.ID, Status: "aborted", Conflict: t.Conflict}
		if t.Decision == commit {
			r.Status = "committed"
			r.Revision = t.Sequence
			j.Published = t.Sequence
			for id := range t.Batches {
				j.Required[id] = t.Sequence
			}
		}
		j.Completed[t.ID] = receipt{Digest: t.Digest, Result: r}
		j.Current = nil
	default:
		panic("unknown coordinator operation")
	}
	return "ok"
}

func (p *partition) read(key string, at uint64) Record {
	h := p.History[key]
	i := sort.Search(len(h), func(i int) bool { return h[i].Revision > at })
	if i == 0 || h[i-1].Value == nil {
		return Record{}
	}
	return h[i-1]
}

func (p *partition) apply(c command) {
	// Fences delayed work from an old leader, even after snapshot compaction.
	if c.Sequence <= p.Finalized {
		return
	}
	if c.Op == prepare {
		if p.Prepared != nil {
			return
		}
		v := &vote{Sequence: c.Sequence, Writes: c.Writes}
		for _, w := range c.Writes {
			if w.IfRevision != nil && p.read(w.Key, c.Sequence-1).Revision != *w.IfRevision {
				v.Conflict = w.Key
				break
			}
		}
		p.Prepared = v
		return
	}
	v := p.Prepared
	if v == nil || v.Sequence != c.Sequence {
		return
	}
	switch c.Op {
	case commit:
		if v.Conflict != "" {
			panic("attempt to commit a rejected vote")
		}
		for _, w := range v.Writes {
			p.History[w.Key] = append(p.History[w.Key], Record{Revision: c.Sequence, Value: w.Value})
		}
	case abort: // discard staged writes
	default:
		panic("unknown shard operation")
	}
	p.Finalized = c.Sequence
	p.Prepared = nil
}

// Snapshot captures immutable bytes under the lock. Persist may overlap Apply.
type snapshot []byte

func (m *machine) Snapshot() (raft.FSMSnapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	b, err := json.Marshal(m.state)
	return snapshot(b), err
}
func (s snapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}
func (snapshot) Release() {}
func (m *machine) Restore(src io.ReadCloser) error {
	defer src.Close()
	var next state
	if err := json.NewDecoder(src).Decode(&next); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if (m.Journal != nil) != (next.Journal != nil) || (m.Shard != nil) != (next.Shard != nil) ||
		(next.Journal != nil && len(m.Journal.Required) != len(next.Journal.Required)) {
		return errors.New("snapshot does not match raft group")
	}
	m.state = next
	m.notify()
	return nil
}
