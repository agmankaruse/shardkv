package store

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func ptr[T any](s T) *T { return &s }

func config(t *testing.T) Config {
	t.Helper()
	for range 40 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := l.Addr().(*net.TCPAddr).Port
		_ = l.Close()
		free := true
		for i := 1; i <= 3; i++ {
			l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port+i))
			if err != nil {
				free = false
				break
			}
			_ = l.Close()
		}
		if free {
			return Config{ID: "a", Dir: t.TempDir(), Shards: 2, Peers: map[string]string{"a": fmt.Sprintf("127.0.0.1:%d", port)}}
		}
	}
	t.Fatal("no free port range")
	return Config{}
}

func ready(t *testing.T, c Config, manual bool) *Node {
	t.Helper()
	n, err := Open(c)
	if err != nil {
		t.Fatal(err)
	}
	if manual {
		n.cancel()
		n.wg.Wait()
	}
	deadline := time.Now().Add(5 * time.Second)
	for _, g := range n.groups {
		for g.raft.State() != raft.Leader {
			if time.Now().After(deadline) {
				n.Close()
				t.Fatal("no leader")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := g.raft.Barrier(time.Second).Error(); err != nil {
			n.Close()
			t.Fatal(err)
		}
	}
	return n
}

func pair(id, value string) Request {
	return Request{ID: id, Writes: []Write{{Key: "a", Value: &value}, {Key: "b", Value: &value}}}
}

func TestSnapshotRecoveryDuringCommit(t *testing.T) {
	c := config(t)
	n := ready(t, c, true)
	if Shard("a", 2) == Shard("b", 2) {
		t.Fatal("test must span shards")
	}
	req := pair("before-crash", "both")
	if err := n.groups[0].submit(command{Op: begin, Request: &req}); err != nil {
		t.Fatal(err)
	}
	n.step() // prepare both participants
	n.step() // record decision, but don't deliver it to both yet
	if cur := n.groups[0].Journal.Current; cur == nil || cur.Decision != commit {
		t.Fatal("decision missing")
	}
	if err := n.groups[1].submit(command{Op: commit, Sequence: 1}); err != nil {
		t.Fatal(err)
	}
	view, err := n.read([]string{"a", "b"}, nil)
	if err != nil || view.Revision != 0 || view.Records["a"].Value != nil || view.Records["b"].Value != nil {
		t.Fatalf("partial read %+v %v", view, err)
	}
	for _, g := range n.groups {
		if err := g.raft.Snapshot().Error(); err != nil {
			t.Fatal(err)
		}
	}
	n.Close()
	n = ready(t, c, false)
	defer n.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	r, err := n.transact(ctx, req)
	if err != nil || r.Revision != 1 {
		t.Fatalf("recovery %+v %v", r, err)
	}
	view, err = n.read([]string{"a", "b"}, nil)
	if err != nil || view.Revision != 1 {
		t.Fatalf("%+v %v", view, err)
	}
	for _, k := range []string{"a", "b"} {
		if *view.Records[k].Value != "both" {
			t.Fatal(view)
		}
	}
}

func TestIdempotencyCASHistoryAndDelete(t *testing.T) {
	n := ready(t, config(t), false)
	defer n.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := n.transact(ctx, pair("same", "start"))
			if err != nil || r.Revision != 1 {
				t.Errorf("%+v %v", r, err)
			}
		}()
	}
	wg.Wait()
	if _, err := n.transact(ctx, pair("same", "changed")); !errors.Is(err, errReuse) {
		t.Fatal("id collision accepted")
	}
	req := pair("conflict", "invalid")
	req.Writes[1].IfRevision = ptr(uint64(0))
	r, err := n.transact(ctx, req)
	if err != nil || r.Status != "aborted" || r.Conflict != "b" {
		t.Fatalf("%+v %v", r, err)
	}
	old, err := n.read([]string{"a", "b"}, nil)
	if err != nil || old.Revision != 1 || *old.Records["a"].Value != "start" {
		t.Fatal(old, err)
	}
	r, err = n.transact(ctx, Request{ID: "delete", Writes: []Write{
		{Key: "a", Delete: true, IfRevision: ptr(uint64(1))}, {Key: "b", Value: ptr("")},
	}})
	if err != nil || r.Revision != 3 {
		t.Fatal(r, err)
	}
	historical, err := n.read([]string{"a"}, ptr(uint64(1)))
	if err != nil || *historical.Records["a"].Value != "start" {
		t.Fatal(historical, err)
	}
	latest, err := n.read([]string{"a", "b"}, nil)
	if err != nil || latest.Records["a"].Value != nil || *latest.Records["b"].Value != "" {
		t.Fatal(latest, err)
	}
	if _, err := n.read([]string{"a"}, ptr(uint64(4))); !errors.Is(err, errFuture) {
		t.Fatal(err)
	}
	r, err = n.transact(ctx, req)
	if err != nil || r.Status != "aborted" {
		t.Fatal(r, err)
	}
}

func TestStaleMessages(t *testing.T) {
	p := partition{History: make(map[string][]Record)}
	for i := uint64(1); i <= 2; i++ {
		p.apply(command{Op: prepare, Sequence: i, Writes: pair("id", fmt.Sprint(i)).Writes})
		p.apply(command{Op: abort, Sequence: i - 1})
		p.apply(command{Op: commit, Sequence: i})
		p.apply(command{Op: prepare, Sequence: i})
		p.apply(command{Op: commit, Sequence: i})
	}
	if p.Prepared != nil || len(p.History["a"]) != 2 || *p.read("a", 2).Value != "2" {
		t.Fatal(p)
	}
}

func TestAPIValidation(t *testing.T) {
	n := ready(t, config(t), false)
	defer n.Close()
	s := n.Handler()
	for _, tc := range []struct {
		method, path, body string
		want               int
	}{
		{"POST", "/v1/txn", `{"id":"x","writes":[]}`, 400},
		{"POST", "/v1/txn", `{"id":"x","writes":[{"key":"k","delete":true,"value":"x"}]}`, 400},
		{"POST", "/v1/txn", `{"id":"x","writes":[{"key":"k","value":"a"},{"key":"k","value":"b"}]}`, 400},
		{"POST", "/v1/txn", `{"id":"x","writes":[{"key":"k","value":"a"}]}`, 200},
		{"POST", "/v1/txn", `{"id":"x","writes":[{"key":"k","value":"b"}]}`, 409},
		{"POST", "/v1/txn", `{"id":"y","writes":[{"key":"k","delete":true,"if_revision":0}]}`, 409},
		{"GET", "/v1/read?key=k&at=2", "", 400},
		{"GET", "/v1/read?key=k", "", 200},
		{"GET", "/v1/read?key=k&at=-1", "", 400},
		{"GET", "/v1/status", "", 200},
		{"GET", "/v1/txn", "", http.StatusMethodNotAllowed},
	} {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if w.Code != tc.want {
			t.Errorf("%+v got %d: %s", tc, w.Code, w.Body.String())
		}
	}
}

func TestRejectTopologyChanges(t *testing.T) {
	c := config(t)
	if err := c.reserve(); err != nil {
		t.Fatal(err)
	}
	c.Shards++
	if c.reserve() == nil {
		t.Fatal("accepted shard count change")
	}
}
