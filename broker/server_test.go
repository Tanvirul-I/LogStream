package broker

import (
	"bufio"
	"net"
	"testing"
	"time"

	"logstream/storage"
)

func TestServerProduceFetchMetadata(t *testing.T) {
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
		MaxInflightPerConn: 4,
		MaxInflightGlobal:  8,
		MaxDiskLatency:     50 * time.Millisecond,
	})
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

	conn, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)

	produceHeader := RequestHeader{
		APIKey:        apiProduce,
		Version:       1,
		CorrelationID: 1,
		ClientID:      "test-client",
	}
	producePayload, err := encodeProduceRequestPayload(ProduceRequest{
		Header:    produceHeader,
		Topic:     "logs",
		Partition: 0,
		Acks:      1,
		Records:   [][]byte{[]byte("first"), []byte("second")},
	})
	if err != nil {
		t.Fatalf("encode produce payload: %v", err)
	}
	respHeader, respPayload := requestFrame(t, writer, reader, produceHeader, producePayload)
	produceResp, err := decodeProduceResponse(respHeader, respPayload)
	if err != nil {
		t.Fatalf("decode produce: %v", err)
	}
	if produceResp.BaseOffset != 0 {
		t.Fatalf("expected base offset 0, got %d", produceResp.BaseOffset)
	}
	if produceResp.ErrorCode != errorNone {
		t.Fatalf("unexpected produce error: %d", produceResp.ErrorCode)
	}

	fetchHeader := RequestHeader{
		APIKey:        apiFetch,
		Version:       1,
		CorrelationID: 2,
		ClientID:      "test-client",
	}
	fetchPayload, err := encodeFetchRequestPayload(FetchRequest{
		Header:    fetchHeader,
		Topic:     "logs",
		Partition: 0,
		Offset:    0,
		MaxBytes:  1024,
	})
	if err != nil {
		t.Fatalf("encode fetch payload: %v", err)
	}
	respHeader, respPayload = requestFrame(t, writer, reader, fetchHeader, fetchPayload)
	fetchResp, err := decodeFetchResponse(respHeader, respPayload)
	if err != nil {
		t.Fatalf("decode fetch: %v", err)
	}
	if len(fetchResp.Records) != 2 {
		t.Fatalf("expected 2 records, got %d", len(fetchResp.Records))
	}
	if fetchResp.HighWatermark != 2 {
		t.Fatalf("expected high watermark 2, got %d", fetchResp.HighWatermark)
	}

	metaHeader := RequestHeader{
		APIKey:        apiMetadata,
		Version:       1,
		CorrelationID: 3,
		ClientID:      "test-client",
	}
	respHeader, respPayload = requestFrame(t, writer, reader, metaHeader, nil)
	metadataResp, err := decodeMetadataResponse(respHeader, respPayload)
	if err != nil {
		t.Fatalf("decode metadata: %v", err)
	}
	if len(metadataResp.Topics) != 1 {
		t.Fatalf("expected 1 topic, got %d", len(metadataResp.Topics))
	}

	snapshot := metrics.Snapshot()
	if snapshot.Requests < 3 {
		t.Fatalf("expected at least 3 requests, got %d", snapshot.Requests)
	}
	if snapshot.BytesIn == 0 || snapshot.BytesOut == 0 {
		t.Fatalf("expected bytes to be recorded")
	}
}

func requestFrame(t *testing.T, writer *bufio.Writer, reader *bufio.Reader, header RequestHeader, payload []byte) (ResponseHeader, []byte) {
	t.Helper()
	frame, err := encodeRequestFrame(header, payload)
	if err != nil {
		t.Fatalf("encode request frame: %v", err)
	}
	if _, err := writer.Write(frame); err != nil {
		t.Fatalf("write frame: %v", err)
	}
	if err := writer.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	respHeaderBytes, respPayload, err := readResponseFrame(reader)
	if err != nil {
		t.Fatalf("read response frame: %v", err)
	}
	respHeader, err := decodeResponseHeader(respHeaderBytes)
	if err != nil {
		t.Fatalf("decode response header: %v", err)
	}
	return respHeader, respPayload
}
