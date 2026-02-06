//go:build soak

package broker

import (
	"testing"
	"time"

	"logstream/storage"
)

func TestSoakAppendFetch(t *testing.T) {
	dir := t.TempDir()
	store, err := storage.Open(storage.Config{
		DataDir:               dir,
		EnableRecordChecksums: true,
	})
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer store.Close()

	deadline := time.Now().Add(2 * time.Second)
	payload := []byte("soak-payload")
	var offset uint64
	for time.Now().Before(deadline) {
		_, err := store.Append("soak", [][]byte{payload})
		if err != nil {
			t.Fatalf("append: %v", err)
		}
		records, nextOffset, err := store.Fetch("soak", offset, 1024*1024)
		if err != nil {
			t.Fatalf("fetch: %v", err)
		}
		if len(records) > 0 {
			offset = nextOffset
		}
	}
}
