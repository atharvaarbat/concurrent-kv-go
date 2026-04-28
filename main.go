package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/concurrentkv/queue"
	"github.com/concurrentkv/server"
	"github.com/concurrentkv/store"
	"github.com/concurrentkv/wal"
)

func main() {
	addr := flag.String("addr", ":31337", "TCP listen address")
	maxKeys := flag.Int("maxkeys", 100000, "Maximum number of keys (LRU capacity)")
	walPath := flag.String("wal", "concurrentkv.wal", "WAL file path")
	flag.Parse()

	kv := store.NewKVStore(*maxKeys)

	// WAL recovery
	var w *wal.WAL
	if _, err := os.Stat(*walPath); err == nil {
		log.Println("Replaying WAL...")
		err := wal.Replay(*walPath, func(rec wal.Record) {
			key := string(rec.Key)
			switch rec.Type {
			case wal.OpSet:
				kv.Set(key, rec.Value, 0) // TTL is not restored via replay; we would need to re‑set TTL separately.
				// We ignore TTL for simplicity – keys with expiry that survived a crash will
				// lose their expiration. A production system would log TTL and re‑apply it.
			case wal.OpDel:
				kv.Del(key)
			}
		})
		if err != nil {
			log.Fatalf("WAL replay failed: %v", err)
		}
		log.Println("WAL replay complete.")
	}
	// Create new WAL
	walInst, err := wal.NewWAL(*walPath)
	if err != nil {
		log.Fatalf("Failed to open WAL: %v", err)
	}
	w = walInst
	defer w.Close()

	// Shared lock‑free queue
	q := queue.NewMPSCQueue()

	// Worker pool (8 workers)
	pool := server.NewWorkerPool(q, kv, w, 8)

	// Start TCP server
	srv := server.NewTCPServer(*addr, q, pool)

	// Graceful shutdown
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		log.Println("Shutting down...")
		// In a real server we'd call srv.Shutdown() – omitted for brevity.
		os.Exit(0)
	}()

	log.Fatal(srv.Run())
}