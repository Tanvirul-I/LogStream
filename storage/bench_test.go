package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func BenchmarkAppendThroughput(b *testing.B) {
	dir := b.TempDir()
	store, err := Open(Config{DataDir: dir, FsyncPolicy: FsyncNever})
	if err != nil {
		b.Fatalf("open storage: %v", err)
	}
	defer store.Close()

	payload := make([]byte, 512)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := store.Append("bench", [][]byte{payload}); err != nil {
			b.Fatalf("append: %v", err)
		}
	}
}

func BenchmarkSeekLatency(b *testing.B) {
	intervals := []uint64{1, 100, 1000}
	for _, interval := range intervals {
		b.Run(fmt.Sprintf("interval_%d", interval), func(b *testing.B) {
			dir := b.TempDir()
			cfg := Config{
				DataDir:               dir,
				FsyncPolicy:           FsyncNever,
				IndexIntervalMessages: interval,
			}
			store, err := Open(cfg)
			if err != nil {
				b.Fatalf("open storage: %v", err)
			}
			defer store.Close()

			records := make([][]byte, 2000)
			for i := range records {
				records[i] = []byte("payload")
			}
			if _, err := store.Append("bench", records); err != nil {
				b.Fatalf("append: %v", err)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				offset := uint64(i % 2000)
				if _, _, err := store.Fetch("bench", offset, 1024); err != nil {
					b.Fatalf("fetch: %v", err)
				}
			}
		})
	}
}

func BenchmarkRecovery(b *testing.B) {
	dir := b.TempDir()
	cfg := Config{
		DataDir:     dir,
		FsyncPolicy: FsyncNever,
	}
	store, err := Open(cfg)
	if err != nil {
		b.Fatalf("open storage: %v", err)
	}
	records := make([][]byte, 1000)
	for i := range records {
		records[i] = []byte("payload")
	}
	if _, err := store.Append("bench", records); err != nil {
		b.Fatalf("append: %v", err)
	}
	if err := store.Close(); err != nil {
		b.Fatalf("close: %v", err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		store, err := Open(cfg)
		if err != nil {
			b.Fatalf("open storage: %v", err)
		}
		if err := store.Close(); err != nil {
			b.Fatalf("close: %v", err)
		}
		if err := os.RemoveAll(filepath.Join(dir, "bench")); err != nil {
			b.Fatalf("cleanup: %v", err)
		}
	}
}
