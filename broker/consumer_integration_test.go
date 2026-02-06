package broker

import (
	"net"
	"testing"
	"time"

	"logstream/storage"
)

func TestConsumerAtLeastOnceCrash(t *testing.T) {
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
	if _, err := manager.CreateTopic("logs", 1, TopicConfig{}); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	if _, err := manager.Produce("logs", 0, [][]byte{
		[]byte("a"),
		[]byte("b"),
		[]byte("c"),
		[]byte("d"),
		[]byte("e"),
	}); err != nil {
		t.Fatalf("produce: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := NewServer("", manager, metrics, testLogger(), ServerConfig{})
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.Serve(listener)
	}()
	defer func() {
		_ = listener.Close()
		select {
		case err := <-serveErr:
			if err != nil {
				t.Fatalf("server error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("server did not exit")
		}
	}()

	consumer, err := DialConsumer(listener.Addr().String(), "group-a", "logs", 0, "consumer-1", 1024)
	if err != nil {
		t.Fatalf("dial consumer: %v", err)
	}
	records, err := consumer.Poll()
	if err != nil {
		t.Fatalf("poll: %v", err)
	}
	if len(records) != 5 {
		t.Fatalf("expected 5 records, got %d", len(records))
	}

	processed := make([]uint64, 0, len(records))
	for i, record := range records {
		processed = append(processed, record.Offset)
		if i == 1 {
			if err := consumer.Commit(record.Offset + 1); err != nil {
				t.Fatalf("commit: %v", err)
			}
		}
	}
	if err := consumer.Close(); err != nil {
		t.Fatalf("close consumer: %v", err)
	}

	consumer2, err := DialConsumer(listener.Addr().String(), "group-a", "logs", 0, "consumer-2", 1024)
	if err != nil {
		t.Fatalf("dial consumer 2: %v", err)
	}
	records2, err := consumer2.Poll()
	if err != nil {
		t.Fatalf("poll 2: %v", err)
	}
	if len(records2) != 3 {
		t.Fatalf("expected 3 records after restart, got %d", len(records2))
	}
	if records2[0].Offset != 2 {
		t.Fatalf("expected restart at offset 2, got %d", records2[0].Offset)
	}
	processed2 := make([]uint64, 0, len(records2))
	for _, record := range records2 {
		processed2 = append(processed2, record.Offset)
	}
	_ = consumer2.Close()

	seen := make(map[uint64]int)
	for _, offset := range processed {
		seen[offset]++
	}
	for _, offset := range processed2 {
		seen[offset]++
	}
	for offset := uint64(0); offset < 5; offset++ {
		if seen[offset] == 0 {
			t.Fatalf("missing offset %d", offset)
		}
	}
	if seen[2] < 2 {
		t.Fatalf("expected duplicate offset 2 after restart")
	}
}
