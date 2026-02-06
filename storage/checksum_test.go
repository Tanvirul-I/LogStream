package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestChecksumDetectionOnReopen(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(Config{
		DataDir:               dir,
		EnableRecordChecksums: true,
	})
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	if _, err := store.Append("logs", [][]byte{[]byte("payload")}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	partitionDir := filepath.Join(dir, "logs")
	entries, err := os.ReadDir(partitionDir)
	if err != nil {
		t.Fatalf("read partition dir: %v", err)
	}
	var segmentPath string
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) == ".log" {
			segmentPath = filepath.Join(partitionDir, entry.Name())
			break
		}
	}
	if segmentPath == "" {
		t.Fatalf("expected segment file")
	}
	segmentData, err := os.ReadFile(segmentPath)
	if err != nil {
		t.Fatalf("read segment: %v", err)
	}
	if len(segmentData) == 0 {
		t.Fatalf("segment file empty")
	}
	segmentData[len(segmentData)-1] ^= 0xFF
	if err := os.WriteFile(segmentPath, segmentData, 0o644); err != nil {
		t.Fatalf("write corrupted segment: %v", err)
	}

	store, err = Open(Config{
		DataDir:               dir,
		EnableRecordChecksums: true,
	})
	if err != nil {
		t.Fatalf("reopen storage: %v", err)
	}
	_, err = store.Append("logs", [][]byte{[]byte("new")})
	if err == nil || !errors.Is(err, ErrCorruptRecord) {
		t.Fatalf("expected ErrCorruptRecord, got %v", err)
	}
}
