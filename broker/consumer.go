package broker

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
)

type ConsumerRecord struct {
	Offset uint64
	Value  []byte
}

type OffsetCommit struct {
	Topic     string
	Partition int32
	Offset    uint64
}

type Consumer struct {
	conn        net.Conn
	reader      *bufio.Reader
	writer      *bufio.Writer
	groupID     string
	topic       string
	partition   int32
	clientID    string
	correlation uint32
	fetchOffset uint64
	maxBytes    uint32
	started     bool
}

func DialConsumer(addr, groupID, topic string, partition int32, clientID string, maxBytes uint32) (*Consumer, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	if maxBytes == 0 {
		maxBytes = 1024 * 1024
	}
	return &Consumer{
		conn:      conn,
		reader:    bufio.NewReader(conn),
		writer:    bufio.NewWriter(conn),
		groupID:   groupID,
		topic:     topic,
		partition: partition,
		clientID:  clientID,
		maxBytes:  maxBytes,
	}, nil
}

func (c *Consumer) Close() error {
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func (c *Consumer) Poll() ([]ConsumerRecord, error) {
	if !c.started {
		offset, err := c.fetchCommittedOffset()
		if err != nil {
			return nil, err
		}
		c.fetchOffset = offset
		c.started = true
	}
	startOffset := c.fetchOffset
	header := c.nextHeader(apiFetch)
	payload, err := encodeFetchRequestPayload(FetchRequest{
		Header:    header,
		Topic:     c.topic,
		Partition: c.partition,
		Offset:    startOffset,
		MaxBytes:  c.maxBytes,
	})
	if err != nil {
		return nil, err
	}
	respHeader, respPayload, err := c.request(header, payload)
	if err != nil {
		return nil, err
	}
	resp, err := decodeFetchResponse(respHeader, respPayload)
	if err != nil {
		return nil, err
	}
	if resp.ErrorCode != errorNone {
		return nil, c.errorForCode(resp.ErrorCode)
	}
	records := make([]ConsumerRecord, 0, len(resp.Records))
	for i, record := range resp.Records {
		records = append(records, ConsumerRecord{
			Offset: startOffset + uint64(i),
			Value:  record,
		})
	}
	c.fetchOffset = resp.HighWatermark
	return records, nil
}

func (c *Consumer) Commit(offset uint64) error {
	return c.CommitOffsets([]OffsetCommit{{
		Topic:     c.topic,
		Partition: c.partition,
		Offset:    offset,
	}})
}

func (c *Consumer) CommitOffsets(offsets []OffsetCommit) error {
	for _, commit := range offsets {
		header := c.nextHeader(apiCommitOffset)
		payload, err := encodeCommitOffsetRequestPayload(CommitOffsetRequest{
			Header:    header,
			GroupID:   c.groupID,
			Topic:     commit.Topic,
			Partition: commit.Partition,
			Offset:    commit.Offset,
		})
		if err != nil {
			return err
		}
		respHeader, respPayload, err := c.request(header, payload)
		if err != nil {
			return err
		}
		resp, err := decodeCommitOffsetResponse(respHeader, respPayload)
		if err != nil {
			return err
		}
		if resp.ErrorCode != errorNone {
			return c.errorForCode(resp.ErrorCode)
		}
	}
	return nil
}

func (c *Consumer) fetchCommittedOffset() (uint64, error) {
	header := c.nextHeader(apiFetchOffset)
	payload, err := encodeFetchOffsetRequestPayload(FetchOffsetRequest{
		Header:    header,
		GroupID:   c.groupID,
		Topic:     c.topic,
		Partition: c.partition,
	})
	if err != nil {
		return 0, err
	}
	respHeader, respPayload, err := c.request(header, payload)
	if err != nil {
		return 0, err
	}
	resp, err := decodeFetchOffsetResponse(respHeader, respPayload)
	if err != nil {
		return 0, err
	}
	if resp.ErrorCode != errorNone {
		return 0, c.errorForCode(resp.ErrorCode)
	}
	return resp.Offset, nil
}

func (c *Consumer) nextHeader(apiKey uint16) RequestHeader {
	c.correlation++
	return RequestHeader{
		APIKey:        apiKey,
		Version:       1,
		CorrelationID: c.correlation,
		ClientID:      c.clientID,
	}
}

func (c *Consumer) request(header RequestHeader, payload []byte) (ResponseHeader, []byte, error) {
	frame, err := encodeRequestFrame(header, payload)
	if err != nil {
		return ResponseHeader{}, nil, err
	}
	if _, err := c.writer.Write(frame); err != nil {
		return ResponseHeader{}, nil, err
	}
	if err := c.writer.Flush(); err != nil {
		return ResponseHeader{}, nil, err
	}
	headerBytes, payloadBytes, err := readResponseFrame(c.reader)
	if err != nil {
		return ResponseHeader{}, nil, err
	}
	respHeader, err := decodeResponseHeader(headerBytes)
	if err != nil {
		return ResponseHeader{}, nil, err
	}
	return respHeader, payloadBytes, nil
}

func (c *Consumer) errorForCode(code uint16) error {
	switch code {
	case errorNone:
		return nil
	case errorUnknownTopic:
		return ErrTopicNotFound
	case errorInvalidPartition:
		return fmt.Errorf("invalid partition")
	case errorInvalidRequest:
		return fmt.Errorf("invalid request")
	case errorThrottled:
		return fmt.Errorf("request throttled")
	default:
		return fmt.Errorf("broker error %d", code)
	}
}

func readResponseFrame(reader *bufio.Reader) ([]byte, []byte, error) {
	headerLen, err := readUint32(reader)
	if err != nil {
		return nil, nil, err
	}
	headerBytes := make([]byte, headerLen)
	if _, err := io.ReadFull(reader, headerBytes); err != nil {
		return nil, nil, err
	}
	payloadLen, err := readUint32(reader)
	if err != nil {
		return nil, nil, err
	}
	payload := make([]byte, payloadLen)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return nil, nil, err
	}
	return bytes.Clone(headerBytes), bytes.Clone(payload), nil
}

var errConsumerClosed = errors.New("consumer connection closed")

func (c *Consumer) Err() error {
	if c.conn == nil {
		return errConsumerClosed
	}
	return nil
}
