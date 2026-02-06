package broker

import (
	"testing"

	"logstream/storage"
)

func TestPartitionManagerProduceFetch(t *testing.T) {
	dir := t.TempDir()
	store, err := storage.Open(storage.Config{DataDir: dir})
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	defer store.Close()

	metadata, err := OpenMetadataStore(dir)
	if err != nil {
		t.Fatalf("open metadata: %v", err)
	}

	offsets, err := OpenOffsetStore(dir)
	if err != nil {
		t.Fatalf("open offsets: %v", err)
	}

	metrics := NewMetrics()
	manager := NewPartitionManager(store, metadata, offsets, metrics, dir)

	_, err = manager.CreateTopic("payments", 1, TopicConfig{})
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}

	offset, err := manager.Produce("payments", 0, [][]byte{[]byte("a"), []byte("b")})
	if err != nil {
		t.Fatalf("produce: %v", err)
	}
	if offset != 0 {
		t.Fatalf("expected offset 0, got %d", offset)
	}

	records, nextOffset, err := manager.Fetch("payments", 0, 0, 1024)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(records))
	}
	if string(records[0].Data) != "a" || string(records[1].Data) != "b" {
		t.Fatalf("unexpected record data: %q %q", string(records[0].Data), string(records[1].Data))
	}
	if nextOffset != 2 {
		t.Fatalf("expected next offset 2, got %d", nextOffset)
	}
}
