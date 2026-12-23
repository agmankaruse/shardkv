package store

import (
	"context"
	"errors"
	"time"

	"github.com/hashicorp/raft"
)

// Only committed FSM entries are evidence. Every process hosts a replica of
// every group, so leaders learn decisions and votes through their local
// replicas, even when the groups have elected different leaders.
func (n *Node) step() {
	meta := n.groups[0]
	meta.mu.RLock()
	if meta.Journal.Current == nil {
		meta.mu.RUnlock()
		return
	}
	t := *meta.Journal.Current // immutable write batches
	meta.mu.RUnlock()

	var conflict string
	all := true
	for id := 1; id < len(n.groups); id++ {
		writes, participates := t.Batches[id]
		if !participates {
			continue
		}
		g := n.groups[id]
		g.mu.RLock()
		v := g.Shard.Prepared
		finished := g.Shard.Finalized >= t.Sequence
		g.mu.RUnlock()
		leader := g.raft.State() == raft.Leader
		if t.Decision == "" {
			if v == nil || v.Sequence != t.Sequence {
				all = false
				if leader && !finished && v == nil {
					_ = g.submit(command{Op: prepare, Sequence: t.Sequence, Writes: writes})
				}
			} else if conflict == "" {
				conflict = v.Conflict
			}
		} else if !finished {
			all = false
			if leader && v != nil && v.Sequence == t.Sequence {
				_ = g.submit(command{Op: t.Decision, Sequence: t.Sequence})
			}
		}
	}
	if !all || meta.raft.State() != raft.Leader {
		return
	}
	op := decide
	if t.Decision != "" {
		op = publish
	}
	// Loss of leadership or a timeout leaves work in the journal. The next
	// iteration resumes at the first missing step. No timeout decides a vote.
	_ = meta.submit(command{Op: op, Sequence: t.Sequence, Conflict: conflict})
}

var (
	errReuse  = errors.New("transaction id reused with different writes")
	errFuture = errors.New("revision is newer than the published snapshot")
	errBehind = errors.New("shard replica catching up")
)

func (n *Node) transact(ctx context.Context, r Request) (Result, error) {
	m := n.groups[0]
	digest := r.digest()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		m.mu.RLock()
		done, found := m.Journal.Completed[r.ID]
		active := m.Journal.Current
		busy := active != nil
		other := busy && active.ID == r.ID && active.Digest != digest
		m.mu.RUnlock()
		if other || (found && done.Digest != digest) {
			return Result{}, errReuse
		}
		if found {
			return done.Result, nil
		}
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		if m.raft.State() != raft.Leader {
			return Result{}, raft.ErrNotLeader
		}
		if !busy {
			if err := m.submit(command{Op: begin, Request: &r}); err != nil {
				return Result{}, err
			}
		}
		select {
		case <-ctx.Done():
			return Result{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

type View struct {
	Revision uint64            `json:"revision"`
	Records  map[string]Record `json:"records"`
}

// A fresh quorum barrier precedes the choice of one timestamp for all keys.
// Never expose logs ahead of publication or stale replicas behind that fence.
func (n *Node) read(keys []string, at *uint64) (View, error) {
	m := n.groups[0]
	if err := m.raft.Barrier(2 * time.Second).Error(); err != nil {
		return View{}, err
	}
	m.mu.RLock()
	rev := m.Journal.Published
	fences := append([]uint64(nil), m.Journal.Required...)
	m.mu.RUnlock()
	if at != nil {
		if *at > rev {
			return View{}, errFuture
		}
		rev = *at
	}
	view := View{Revision: rev, Records: make(map[string]Record, len(keys))}
	for _, k := range keys {
		id := Shard(k, n.cfg.Shards)
		g := n.groups[id]
		g.mu.RLock()
		if g.Shard.Finalized < fences[id] {
			g.mu.RUnlock()
			return View{}, errBehind
		}
		view.Records[k] = g.Shard.read(k, rev)
		g.mu.RUnlock()
	}
	return view, nil
}
