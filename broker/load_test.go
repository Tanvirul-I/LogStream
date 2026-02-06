package broker

import (
	"bufio"
	"net"
	"testing"
	"time"

	"logstream/storage"
)

func TestBackpressureSpike(t *testing.T) {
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

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := NewServer("", manager, metrics, testLogger(), ServerConfig{
		MaxInflightPerConn: 2,
		MaxInflightGlobal:  4,
		MaxDiskLatency:     10 * time.Millisecond,
		BaseThrottle:       10 * time.Millisecond,
		MaxThrottle:        100 * time.Millisecond,
	})
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.Serve(listener)
	}()
	defer func() {
		_ = listener.Close()
		_ = <-serveErr
	}()

	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

	metrics.ObserveDiskLatency(200 * time.Millisecond)

	const totalRequests = 12
	for i := 0; i < totalRequests; i++ {
		header := RequestHeader{
			APIKey:        apiProduce,
			Version:       1,
			CorrelationID: uint32(i + 1),
			ClientID:      "load-client",
		}
		payload, err := encodeProduceRequestPayload(ProduceRequest{
			Header:    header,
			Topic:     "logs",
			Partition: 0,
			Acks:      1,
			Records:   [][]byte{[]byte("payload")},
		})
		if err != nil {
			t.Fatalf("encode payload: %v", err)
		}
		frame, err := encodeRequestFrame(header, payload)
		if err != nil {
			t.Fatalf("encode frame: %v", err)
		}
		if _, err := writer.Write(frame); err != nil {
			t.Fatalf("write frame: %v", err)
		}
	}
	if err := writer.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	throttled := 0
	for i := 0; i < totalRequests; i++ {
		respHeaderBytes, respPayload, err := readResponseFrame(reader)
		if err != nil {
			t.Fatalf("read response frame: %v", err)
		}
		respHeader, err := decodeResponseHeader(respHeaderBytes)
		if err != nil {
			t.Fatalf("decode response header: %v", err)
		}
		if respHeader.APIKey != apiProduce {
			t.Fatalf("expected produce response, got %d", respHeader.APIKey)
		}
		resp, err := decodeProduceResponse(respHeader, respPayload)
		if err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.ErrorCode == errorThrottled {
			throttled++
		}
	}
	if throttled == 0 {
		t.Fatalf("expected throttled responses during spike")
	}
}
