package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/agmankaruse/shardkv/internal/store"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	id := flag.String("node", "a", "stable node ID")
	dir := flag.String("data", "./data", "private data directory for this node")
	peerList := flag.String("peers", "a=127.0.0.1:7100", "comma-separated ID=IP:HTTP_PORT voters")
	shards := flag.Int("shards", 2, "number of data shards (1 to 32)")
	flag.Parse()
	peers, err := store.ParsePeers(*peerList)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	node, err := store.Open(store.Config{ID: *id, Dir: *dir, Peers: peers, Shards: *shards})
	if err != nil {
		return err
	}
	defer node.Close()
	srv := http.Server{Addr: peers[*id], Handler: node.Handler(), ReadHeaderTimeout: 4 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 12 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 128 << 10}
	failed := make(chan error, 1)
	go func() { failed <- srv.ListenAndServe() }()
	log.Printf("node=%s http=%s data_shards=%d", *id, srv.Addr, *shards)
	select {
	case <-ctx.Done():
		timeout, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(timeout)
	case err := <-failed:
		return fmt.Errorf("http server: %w", err)
	}
}
