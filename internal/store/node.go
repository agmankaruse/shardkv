package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/raft"
	bolt "github.com/hashicorp/raft-boltdb/v2"
)

type Config struct {
	ID     string
	Dir    string `json:"-"`
	Peers  map[string]string
	Shards int
}

func ParsePeers(list string) (map[string]string, error) {
	peers := make(map[string]string)
	for _, p := range strings.Split(list, ",") {
		id, addr, ok := strings.Cut(p, "=")
		if !ok || id == "" || addr == "" || peers[id] != "" {
			return nil, fmt.Errorf("bad or duplicate peer %q", p)
		}
		peers[id] = addr
	}
	return peers, nil
}

func (c Config) check() error {
	if c.Peers[c.ID] == "" || c.Dir == "" || c.Shards < 1 || c.Shards > 32 {
		return errors.New("provide local peer, data dir and 1-32 shards")
	}
	used := map[string]bool{}
	for _, peer := range c.Peers {
		host, port, err := net.SplitHostPort(peer)
		if err != nil || net.ParseIP(host) == nil {
			return fmt.Errorf("expected IP:port, got %q", peer)
		}
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65534-c.Shards {
			return errors.New("invalid port range")
		}
		for i := 0; i <= c.Shards+1; i++ {
			addr := net.JoinHostPort(net.ParseIP(host).String(), strconv.Itoa(n+i))
			if used[addr] {
				return fmt.Errorf("overlapping port %s", addr)
			}
			used[addr] = true
		}
	}
	return nil
}

func (c Config) reserve() error {
	if err := c.check(); err != nil {
		return err
	}
	if err := os.MkdirAll(c.Dir, 0700); err != nil {
		return err
	}
	path := filepath.Join(c.Dir, "cluster.json")
	// Topology and the hash modulus must stay fixed across restarts.
	buf, _ := json.Marshal(c)
	old, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return os.WriteFile(path, buf, 0600)
	}
	if err != nil {
		return err
	}
	if !bytes.Equal(buf, old) {
		return errors.New("cluster configuration differs from data directory")
	}
	return nil
}

func (c Config) voters(groupID int) raft.Configuration {
	var peers []raft.Server
	for id, addr := range c.Peers {
		host, port, _ := net.SplitHostPort(addr)
		p, _ := strconv.Atoi(port)
		peers = append(peers, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(net.JoinHostPort(host, strconv.Itoa(p+1+groupID))), Suffrage: raft.Voter})
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].ID < peers[j].ID })
	return raft.Configuration{Servers: peers}
}

type group struct {
	*machine
	raft      *raft.Raft
	store     *bolt.BoltStore
	transport *raft.NetworkTransport
}

func (g *group) close() {
	if g.raft != nil {
		_ = g.raft.Shutdown().Error()
	}
	if g.transport != nil {
		_ = g.transport.Close()
	}
	if g.store != nil {
		_ = g.store.Close()
	}
}

func openGroup(c Config, id int, notify func()) (*group, error) {
	path := filepath.Join(c.Dir, fmt.Sprintf("group-%02d", id))
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, err
	}
	g := &group{machine: newMachine(id, c.Shards, notify)}
	ready := false
	defer func() {
		if !ready {
			g.close()
		}
	}()
	var err error
	g.store, err = bolt.NewBoltStore(filepath.Join(path, "raft.db"))
	if err != nil {
		return nil, err
	}
	snapshots, err := raft.NewFileSnapshotStore(path, 2, io.Discard)
	if err != nil {
		return nil, err
	}
	existing, err := raft.HasExistingState(g.store, g.store, snapshots)
	if err != nil {
		return nil, err
	}
	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID(c.ID)
	cfg.LogLevel = "ERROR"
	cfg.HeartbeatTimeout = 450 * time.Millisecond
	cfg.ElectionTimeout = 450 * time.Millisecond
	cfg.LeaderLeaseTimeout = 250 * time.Millisecond
	cfg.CommitTimeout = 15 * time.Millisecond
	cfg.SnapshotThreshold = 512
	cfg.SnapshotInterval = 30 * time.Second
	cfg.TrailingLogs = 128
	voters := c.voters(id)
	for _, member := range voters.Servers {
		if member.ID == cfg.LocalID {
			g.transport, err = raft.NewTCPTransport(string(member.Address), nil, 4, 2*time.Second, io.Discard)
			if err != nil {
				return nil, err
			}
		}
	}
	// Each fresh replica gets exactly the same configuration at index 1.
	if !existing {
		if err = raft.BootstrapCluster(cfg, g.store, g.store, snapshots, g.transport, voters); err != nil {
			return nil, err
		}
	}
	g.raft, err = raft.NewRaft(cfg, g.machine, g.store, g.store, snapshots, g.transport)
	if err != nil {
		return nil, err
	}
	ready = true
	return g, nil
}

func (g *group) submit(c command) error {
	data, err := json.Marshal(c)
	if err != nil {
		return err
	}
	return g.raft.Apply(data, 2*time.Second).Error()
}

type Node struct {
	cfg    Config
	groups []*group
	wake   chan struct{}
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func Open(cfg Config) (*Node, error) {
	if err := cfg.reserve(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{cfg: cfg, wake: make(chan struct{}, 1), cancel: cancel}
	for id := 0; id <= cfg.Shards; id++ {
		g, err := openGroup(cfg, id, n.signal)
		if err != nil {
			n.Close()
			return nil, fmt.Errorf("group %d: %w", id, err)
		}
		n.groups = append(n.groups, g)
	}
	n.wg.Add(1)
	go n.run(ctx)
	return n, nil
}

func (n *Node) Close() {
	n.cancel()
	n.wg.Wait()
	for _, g := range n.groups {
		g.close()
	}
}

func (n *Node) signal() {
	select {
	case n.wake <- struct{}{}:
	default:
	}
}

func (n *Node) run(ctx context.Context) {
	defer n.wg.Done()
	// Also retry on a timer: a leader election need not change the FSM.
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-n.wake:
		}
		n.step()
	}
}
