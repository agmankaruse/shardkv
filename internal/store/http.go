package store

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"time"
)

func jsonReply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func failure(w http.ResponseWriter, code int, msg string) {
	jsonReply(w, code, map[string]string{"error": msg})
}

func unavailable(w http.ResponseWriter) {
	w.Header().Set("Retry-After", "1")
	failure(w, 503, "leader or replica unavailable; retry writes with the same id and payload")
}

func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/status", n.status)
	mux.Handle("POST /v1/txn", n.route(n.writeHTTP))
	mux.Handle("GET /v1/read", n.route(n.readHTTP))
	return mux
}

// Forward once to a statically configured peer. Never follow a client-supplied
// address or redirect to a dynamic leader URL.
func (n *Node) route(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		r = r.WithContext(ctx)
		m := n.groups[0]
		_, leader := m.raft.LeaderWithID()
		if string(leader) == n.cfg.ID {
			next(w, r)
			return
		}
		addr, ok := n.cfg.Peers[string(leader)]
		if !ok || r.Header.Get("X-ShardKV-Forwarded") != "" || r.Header.Get("Upgrade") != "" {
			unavailable(w)
			return
		}
		p := httputil.ReverseProxy{
			Rewrite: func(p *httputil.ProxyRequest) {
				p.SetURL(&url.URL{Scheme: "http", Host: addr})
				p.Out.Header.Set("X-ShardKV-Forwarded", "1")
			},
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) { unavailable(w) },
		}
		p.ServeHTTP(w, r)
	}
}

func (n *Node) status(w http.ResponseWriter, r *http.Request) {
	leaders := make([]string, len(n.groups))
	for i, g := range n.groups {
		_, leader := g.raft.LeaderWithID()
		leaders[i] = string(leader)
	}
	m := n.groups[0]
	m.mu.RLock()
	pub := m.Journal.Published
	pending := m.Journal.Current != nil
	m.mu.RUnlock()
	jsonReply(w, 200, map[string]any{"node": n.cfg.ID, "leaders": leaders, "local_revision": pub, "pending": pending})
}

func (n *Node) writeHTTP(w http.ResponseWriter, r *http.Request) {
	var req Request
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128<<10))
	d.DisallowUnknownFields()
	if d.Decode(&req) != nil || d.Decode(new(any)) != io.EOF {
		failure(w, 400, "expected one JSON transaction up to 128 KiB")
		return
	}
	if err := req.validate(); err != nil {
		failure(w, 400, err.Error())
		return
	}
	result, err := n.transact(r.Context(), req)
	switch {
	case errors.Is(err, errReuse):
		failure(w, 409, err.Error())
	case err != nil:
		unavailable(w)
	case result.Status == "aborted":
		jsonReply(w, 409, result)
	default:
		jsonReply(w, 200, result)
	}
}

func (n *Node) readHTTP(w http.ResponseWriter, r *http.Request) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	keys := q["key"]
	if err != nil || len(keys) == 0 || len(keys) > 128 || len(q["at"]) > 1 {
		failure(w, 400, "expected 1-128 keys and at most one revision")
		return
	}
	for _, key := range keys {
		if key == "" || len(key) > 512 {
			failure(w, 400, "key must be 1-512 bytes")
			return
		}
	}
	var at *uint64
	if q.Has("at") {
		rev, err := strconv.ParseUint(q.Get("at"), 10, 64)
		if err != nil {
			failure(w, 400, "expected a non-negative integer revision")
			return
		}
		at = &rev
	}
	view, err := n.read(keys, at)
	switch {
	case errors.Is(err, errFuture):
		failure(w, 400, err.Error())
	case err != nil:
		unavailable(w)
	default:
		jsonReply(w, 200, view)
	}
}
