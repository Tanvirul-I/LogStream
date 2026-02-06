package broker

import (
	"encoding/hex"
	"testing"
)

func TestProtocolGoldenVectors(t *testing.T) {
	produceHeader := RequestHeader{
		APIKey:        apiProduce,
		Version:       1,
		CorrelationID: 42,
		ClientID:      "producer-1",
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
	produceFrame, err := encodeRequestFrame(produceHeader, producePayload)
	if err != nil {
		t.Fatalf("encode produce frame: %v", err)
	}
	expectedProduceHex := "00000014000100010000002a000a70726f64756365722d310000002300046c6f677300000000000100000002000000056669727374000000067365636f6e64"
	if hex.EncodeToString(produceFrame) != expectedProduceHex {
		t.Fatalf("produce frame mismatch\nexpected: %s\nactual:   %s", expectedProduceHex, hex.EncodeToString(produceFrame))
	}

	fetchHeader := RequestHeader{
		APIKey:        apiFetch,
		Version:       1,
		CorrelationID: 43,
		ClientID:      "consumer-1",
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
	fetchFrame, err := encodeRequestFrame(fetchHeader, fetchPayload)
	if err != nil {
		t.Fatalf("encode fetch frame: %v", err)
	}
	expectedFetchHex := "00000014000200010000002b000a636f6e73756d65722d310000001600046c6f677300000000000000000000000000000400"
	if hex.EncodeToString(fetchFrame) != expectedFetchHex {
		t.Fatalf("fetch frame mismatch\nexpected: %s\nactual:   %s", expectedFetchHex, hex.EncodeToString(fetchFrame))
	}

	respHeader := ResponseHeader{
		APIKey:        apiProduce,
		Version:       1,
		CorrelationID: 42,
	}
	respPayload, err := encodeProduceResponse(ProduceResponse{
		Header:     respHeader,
		BaseOffset: 12,
		ErrorCode:  errorNone,
		ThrottleMs: 0,
	})
	if err != nil {
		t.Fatalf("encode produce response payload: %v", err)
	}
	respFrame, err := encodeResponseFrame(respHeader, respPayload)
	if err != nil {
		t.Fatalf("encode produce response frame: %v", err)
	}
	expectedRespHex := "0000000a000100010000002a00000000000e000000000000000c000000000000"
	if hex.EncodeToString(respFrame) != expectedRespHex {
		t.Fatalf("produce response frame mismatch\nexpected: %s\nactual:   %s", expectedRespHex, hex.EncodeToString(respFrame))
	}
}
