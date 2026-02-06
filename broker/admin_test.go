package broker

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"logstream/storage"
)

func TestAdminEndpoints(t *testing.T) {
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

	manager := NewPartitionManager(store, metadata, offsets, NewMetrics(), dir)
	admin := NewAdminServer(":0", manager, NewMetrics(), testLogger())
	server := httptest.NewServer(admin.Handler())
	defer server.Close()

	payload, _ := json.Marshal(map[string]any{"name": "events", "partitions": 2})
	resp, err := http.Post(server.URL+"/topics", "application/json", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("expected status 201, got %d", resp.StatusCode)
	}

	resp, err = http.Get(server.URL + "/topics")
	if err != nil {
		t.Fatalf("list topics: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}

	resp, err = http.Get(server.URL + "/topics/events")
	if err != nil {
		t.Fatalf("describe topic: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}

	resp, err = http.Get(server.URL + "/metrics")
	if err != nil {
		t.Fatalf("metrics: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected status 200, got %d", resp.StatusCode)
	}
}
