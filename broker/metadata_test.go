package broker

import (
	"os"
	"path/filepath"
	"testing"
)

func TestMetadataStorePersistsTopics(t *testing.T) {
	dir := t.TempDir()
	store, err := OpenMetadataStore(dir)
	if err != nil {
		t.Fatalf("open metadata store: %v", err)
	}

	_, err = store.CreateTopic("orders", 2, TopicConfig{}, dir)
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}

	store, err = OpenMetadataStore(dir)
	if err != nil {
		t.Fatalf("reopen metadata store: %v", err)
	}

	meta, err := store.DescribeTopic("orders")
	if err != nil {
		t.Fatalf("describe topic: %v", err)
	}
	if meta.PartitionCount != 2 {
		t.Fatalf("expected 2 partitions, got %d", meta.PartitionCount)
	}
	if len(meta.Partitions) != 2 {
		t.Fatalf("expected 2 partition metadata entries, got %d", len(meta.Partitions))
	}
	if meta.Partitions[0].Path == "" {
		t.Fatalf("expected partition path to be set")
	}
	if _, err := os.Stat(filepath.Join(dir, "metadata.json")); err != nil {
		t.Fatalf("expected metadata.json to exist: %v", err)
	}
}
