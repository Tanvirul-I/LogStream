package broker

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"time"
)

const (
	apiProduce      uint16 = 1
	apiFetch        uint16 = 2
	apiMetadata     uint16 = 3
	apiHeartbeat    uint16 = 4
	apiCommitOffset uint16 = 5
	apiFetchOffset  uint16 = 6
	apiJoinGroup    uint16 = 7
	apiSyncGroup    uint16 = 8
	apiLeaveGroup   uint16 = 9
)

const (
	errorNone uint16 = iota
	errorUnknownTopic
	errorInvalidPartition
	errorInvalidRequest
	errorThrottled
	errorInternal
	errorGroupNotFound
	errorUnknownMember
	errorInvalidGeneration
	errorRebalanceInProgress
)

const (
	maxFrameSize  = 10 * 1024 * 1024
	maxHeaderSize = 64 * 1024
)

type RequestHeader struct {
	APIKey        uint16
	Version       uint16
	CorrelationID uint32
	ClientID      string
}

type ResponseHeader struct {
	APIKey        uint16
	Version       uint16
	CorrelationID uint32
}

type ProduceRequest struct {
	Header    RequestHeader
	Topic     string
	Partition int32
	Acks      int16
	Records   [][]byte
}

type FetchRequest struct {
	Header    RequestHeader
	Topic     string
	Partition int32
	Offset    uint64
	MaxBytes  uint32
}

type MetadataRequest struct {
	Header RequestHeader
}

type HeartbeatRequest struct {
	Header       RequestHeader
	GroupID      string
	MemberID     string
	GenerationID int32
}

type CommitOffsetRequest struct {
	Header    RequestHeader
	GroupID   string
	Topic     string
	Partition int32
	Offset    uint64
}

type FetchOffsetRequest struct {
	Header    RequestHeader
	GroupID   string
	Topic     string
	Partition int32
}

type ProduceResponse struct {
	Header     ResponseHeader
	BaseOffset uint64
	ErrorCode  uint16
	ThrottleMs uint32
}

type FetchResponse struct {
	Header        ResponseHeader
	Records       [][]byte
	HighWatermark uint64
	ErrorCode     uint16
}

type MetadataResponse struct {
	Header    ResponseHeader
	Topics    []TopicMetadata
	ErrorCode uint16
}

type HeartbeatResponse struct {
	Header    ResponseHeader
	ErrorCode uint16
}

type CommitOffsetResponse struct {
	Header    ResponseHeader
	ErrorCode uint16
}

type FetchOffsetResponse struct {
	Header    ResponseHeader
	Offset    uint64
	ErrorCode uint16
}

type GroupMemberInfo struct {
	MemberID string
	ClientID string
}

type JoinGroupRequest struct {
	Header              RequestHeader
	GroupID             string
	MemberID            string
	ClientID            string
	Topic               string
	SessionTimeoutMs    uint32
	HeartbeatIntervalMs uint32
	Assignor            string
}

type JoinGroupResponse struct {
	Header       ResponseHeader
	ErrorCode    uint16
	GenerationID int32
	LeaderID     string
	MemberID     string
	Members      []GroupMemberInfo
}

type SyncGroupRequest struct {
	Header       RequestHeader
	GroupID      string
	MemberID     string
	GenerationID int32
}

type SyncGroupResponse struct {
	Header       ResponseHeader
	ErrorCode    uint16
	GenerationID int32
	Topic        string
	Partitions   []int32
}

type LeaveGroupRequest struct {
	Header   RequestHeader
	GroupID  string
	MemberID string
}

type LeaveGroupResponse struct {
	Header    ResponseHeader
	ErrorCode uint16
}

func readFrame(reader io.Reader) (RequestHeader, []byte, error) {
	var header RequestHeader
	headerLen, err := readUint32(reader)
	if err != nil {
		return header, nil, err
	}
	if headerLen == 0 || headerLen > maxHeaderSize {
		return header, nil, errors.New("invalid header length")
	}
	headerBytes := make([]byte, headerLen)
	if _, err := io.ReadFull(reader, headerBytes); err != nil {
		return header, nil, err
	}
	header, err = decodeRequestHeader(headerBytes)
	if err != nil {
		return header, nil, err
	}
	payloadLen, err := readUint32(reader)
	if err != nil {
		return header, nil, err
	}
	if payloadLen > maxFrameSize {
		return header, nil, errors.New("invalid payload length")
	}
	payload := make([]byte, payloadLen)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return header, nil, err
	}
	return header, payload, nil
}

func writeFrame(writer io.Writer, header ResponseHeader, payload []byte) error {
	headerBytes, err := encodeResponseHeader(header)
	if err != nil {
		return err
	}
	if err := writeUint32(writer, uint32(len(headerBytes))); err != nil {
		return err
	}
	if _, err := writer.Write(headerBytes); err != nil {
		return err
	}
	if err := writeUint32(writer, uint32(len(payload))); err != nil {
		return err
	}
	if _, err := writer.Write(payload); err != nil {
		return err
	}
	return nil
}

func decodeRequestHeader(data []byte) (RequestHeader, error) {
	reader := bytes.NewReader(data)
	apiKey, err := readUint16(reader)
	if err != nil {
		return RequestHeader{}, err
	}
	version, err := readUint16(reader)
	if err != nil {
		return RequestHeader{}, err
	}
	correlationID, err := readUint32(reader)
	if err != nil {
		return RequestHeader{}, err
	}
	clientID, err := readString(reader)
	if err != nil {
		return RequestHeader{}, err
	}
	if reader.Len() != 0 {
		return RequestHeader{}, errors.New("unexpected header data")
	}
	return RequestHeader{
		APIKey:        apiKey,
		Version:       version,
		CorrelationID: correlationID,
		ClientID:      clientID,
	}, nil
}

func encodeRequestHeader(header RequestHeader) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeUint16(&buf, header.APIKey); err != nil {
		return nil, err
	}
	if err := writeUint16(&buf, header.Version); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, header.CorrelationID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, header.ClientID); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeResponseHeader(header ResponseHeader) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeUint16(&buf, header.APIKey); err != nil {
		return nil, err
	}
	if err := writeUint16(&buf, header.Version); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, header.CorrelationID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, ""); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeProduceRequest(header RequestHeader, payload []byte) (ProduceRequest, error) {
	reader := bytes.NewReader(payload)
	topic, err := readString(reader)
	if err != nil {
		return ProduceRequest{}, err
	}
	partition, err := readInt32(reader)
	if err != nil {
		return ProduceRequest{}, err
	}
	acks, err := readInt16(reader)
	if err != nil {
		return ProduceRequest{}, err
	}
	count, err := readUint32(reader)
	if err != nil {
		return ProduceRequest{}, err
	}
	records := make([][]byte, 0, count)
	for i := uint32(0); i < count; i++ {
		record, err := readBytes(reader)
		if err != nil {
			return ProduceRequest{}, err
		}
		records = append(records, record)
	}
	if reader.Len() != 0 {
		return ProduceRequest{}, errors.New("unexpected produce payload data")
	}
	return ProduceRequest{
		Header:    header,
		Topic:     topic,
		Partition: partition,
		Acks:      acks,
		Records:   records,
	}, nil
}

func decodeFetchRequest(header RequestHeader, payload []byte) (FetchRequest, error) {
	reader := bytes.NewReader(payload)
	topic, err := readString(reader)
	if err != nil {
		return FetchRequest{}, err
	}
	partition, err := readInt32(reader)
	if err != nil {
		return FetchRequest{}, err
	}
	offset, err := readUint64(reader)
	if err != nil {
		return FetchRequest{}, err
	}
	maxBytes, err := readUint32(reader)
	if err != nil {
		return FetchRequest{}, err
	}
	if reader.Len() != 0 {
		return FetchRequest{}, errors.New("unexpected fetch payload data")
	}
	return FetchRequest{
		Header:    header,
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
		MaxBytes:  maxBytes,
	}, nil
}

func decodeCommitOffsetRequest(header RequestHeader, payload []byte) (CommitOffsetRequest, error) {
	reader := bytes.NewReader(payload)
	groupID, err := readString(reader)
	if err != nil {
		return CommitOffsetRequest{}, err
	}
	topic, err := readString(reader)
	if err != nil {
		return CommitOffsetRequest{}, err
	}
	partition, err := readInt32(reader)
	if err != nil {
		return CommitOffsetRequest{}, err
	}
	offset, err := readUint64(reader)
	if err != nil {
		return CommitOffsetRequest{}, err
	}
	if reader.Len() != 0 {
		return CommitOffsetRequest{}, errors.New("unexpected commit offset payload data")
	}
	return CommitOffsetRequest{
		Header:    header,
		GroupID:   groupID,
		Topic:     topic,
		Partition: partition,
		Offset:    offset,
	}, nil
}

func decodeHeartbeatRequest(header RequestHeader, payload []byte) (HeartbeatRequest, error) {
	reader := bytes.NewReader(payload)
	groupID, err := readString(reader)
	if err != nil {
		return HeartbeatRequest{}, err
	}
	memberID, err := readString(reader)
	if err != nil {
		return HeartbeatRequest{}, err
	}
	generationID, err := readInt32(reader)
	if err != nil {
		return HeartbeatRequest{}, err
	}
	if reader.Len() != 0 {
		return HeartbeatRequest{}, errors.New("unexpected heartbeat payload data")
	}
	return HeartbeatRequest{
		Header:       header,
		GroupID:      groupID,
		MemberID:     memberID,
		GenerationID: generationID,
	}, nil
}

func decodeJoinGroupRequest(header RequestHeader, payload []byte) (JoinGroupRequest, error) {
	reader := bytes.NewReader(payload)
	groupID, err := readString(reader)
	if err != nil {
		return JoinGroupRequest{}, err
	}
	memberID, err := readString(reader)
	if err != nil {
		return JoinGroupRequest{}, err
	}
	clientID, err := readString(reader)
	if err != nil {
		return JoinGroupRequest{}, err
	}
	topic, err := readString(reader)
	if err != nil {
		return JoinGroupRequest{}, err
	}
	sessionTimeout, err := readUint32(reader)
	if err != nil {
		return JoinGroupRequest{}, err
	}
	heartbeatInterval, err := readUint32(reader)
	if err != nil {
		return JoinGroupRequest{}, err
	}
	assignor, err := readString(reader)
	if err != nil {
		return JoinGroupRequest{}, err
	}
	if reader.Len() != 0 {
		return JoinGroupRequest{}, errors.New("unexpected join group payload data")
	}
	return JoinGroupRequest{
		Header:              header,
		GroupID:             groupID,
		MemberID:            memberID,
		ClientID:            clientID,
		Topic:               topic,
		SessionTimeoutMs:    sessionTimeout,
		HeartbeatIntervalMs: heartbeatInterval,
		Assignor:            assignor,
	}, nil
}

func decodeSyncGroupRequest(header RequestHeader, payload []byte) (SyncGroupRequest, error) {
	reader := bytes.NewReader(payload)
	groupID, err := readString(reader)
	if err != nil {
		return SyncGroupRequest{}, err
	}
	memberID, err := readString(reader)
	if err != nil {
		return SyncGroupRequest{}, err
	}
	generationID, err := readInt32(reader)
	if err != nil {
		return SyncGroupRequest{}, err
	}
	if reader.Len() != 0 {
		return SyncGroupRequest{}, errors.New("unexpected sync group payload data")
	}
	return SyncGroupRequest{
		Header:       header,
		GroupID:      groupID,
		MemberID:     memberID,
		GenerationID: generationID,
	}, nil
}

func decodeLeaveGroupRequest(header RequestHeader, payload []byte) (LeaveGroupRequest, error) {
	reader := bytes.NewReader(payload)
	groupID, err := readString(reader)
	if err != nil {
		return LeaveGroupRequest{}, err
	}
	memberID, err := readString(reader)
	if err != nil {
		return LeaveGroupRequest{}, err
	}
	if reader.Len() != 0 {
		return LeaveGroupRequest{}, errors.New("unexpected leave group payload data")
	}
	return LeaveGroupRequest{
		Header:   header,
		GroupID:  groupID,
		MemberID: memberID,
	}, nil
}

func decodeFetchOffsetRequest(header RequestHeader, payload []byte) (FetchOffsetRequest, error) {
	reader := bytes.NewReader(payload)
	groupID, err := readString(reader)
	if err != nil {
		return FetchOffsetRequest{}, err
	}
	topic, err := readString(reader)
	if err != nil {
		return FetchOffsetRequest{}, err
	}
	partition, err := readInt32(reader)
	if err != nil {
		return FetchOffsetRequest{}, err
	}
	if reader.Len() != 0 {
		return FetchOffsetRequest{}, errors.New("unexpected fetch offset payload data")
	}
	return FetchOffsetRequest{
		Header:    header,
		GroupID:   groupID,
		Topic:     topic,
		Partition: partition,
	}, nil
}

func encodeProduceResponse(resp ProduceResponse) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeUint64(&buf, resp.BaseOffset); err != nil {
		return nil, err
	}
	if err := writeUint16(&buf, resp.ErrorCode); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, resp.ThrottleMs); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeFetchResponse(resp FetchResponse) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeUint64(&buf, resp.HighWatermark); err != nil {
		return nil, err
	}
	if err := writeUint16(&buf, resp.ErrorCode); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, uint32(len(resp.Records))); err != nil {
		return nil, err
	}
	for _, record := range resp.Records {
		if err := writeBytes(&buf, record); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

func encodeMetadataResponse(resp MetadataResponse) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeUint16(&buf, resp.ErrorCode); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, uint32(len(resp.Topics))); err != nil {
		return nil, err
	}
	for _, topic := range resp.Topics {
		if err := writeString(&buf, topic.Name); err != nil {
			return nil, err
		}
		if err := writeInt32(&buf, int32(topic.PartitionCount)); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

func encodeHeartbeatResponse(resp HeartbeatResponse) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeUint16(&buf, resp.ErrorCode); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeJoinGroupResponse(resp JoinGroupResponse) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeUint16(&buf, resp.ErrorCode); err != nil {
		return nil, err
	}
	if err := writeInt32(&buf, resp.GenerationID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, resp.LeaderID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, resp.MemberID); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, uint32(len(resp.Members))); err != nil {
		return nil, err
	}
	for _, member := range resp.Members {
		if err := writeString(&buf, member.MemberID); err != nil {
			return nil, err
		}
		if err := writeString(&buf, member.ClientID); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

func encodeSyncGroupResponse(resp SyncGroupResponse) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeUint16(&buf, resp.ErrorCode); err != nil {
		return nil, err
	}
	if err := writeInt32(&buf, resp.GenerationID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, resp.Topic); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, uint32(len(resp.Partitions))); err != nil {
		return nil, err
	}
	for _, partition := range resp.Partitions {
		if err := writeInt32(&buf, partition); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

func encodeLeaveGroupResponse(resp LeaveGroupResponse) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeUint16(&buf, resp.ErrorCode); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeCommitOffsetResponse(resp CommitOffsetResponse) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeUint16(&buf, resp.ErrorCode); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeFetchOffsetResponse(resp FetchOffsetResponse) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeUint64(&buf, resp.Offset); err != nil {
		return nil, err
	}
	if err := writeUint16(&buf, resp.ErrorCode); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeResponseHeader(data []byte) (ResponseHeader, error) {
	reader := bytes.NewReader(data)
	apiKey, err := readUint16(reader)
	if err != nil {
		return ResponseHeader{}, err
	}
	version, err := readUint16(reader)
	if err != nil {
		return ResponseHeader{}, err
	}
	correlationID, err := readUint32(reader)
	if err != nil {
		return ResponseHeader{}, err
	}
	_, err = readString(reader)
	if err != nil {
		return ResponseHeader{}, err
	}
	if reader.Len() != 0 {
		return ResponseHeader{}, errors.New("unexpected response header data")
	}
	return ResponseHeader{
		APIKey:        apiKey,
		Version:       version,
		CorrelationID: correlationID,
	}, nil
}

func readUint16(r io.Reader) (uint16, error) {
	var val uint16
	if err := binary.Read(r, binary.BigEndian, &val); err != nil {
		return 0, err
	}
	return val, nil
}

func readInt16(r io.Reader) (int16, error) {
	var val int16
	if err := binary.Read(r, binary.BigEndian, &val); err != nil {
		return 0, err
	}
	return val, nil
}

func readUint32(r io.Reader) (uint32, error) {
	var val uint32
	if err := binary.Read(r, binary.BigEndian, &val); err != nil {
		return 0, err
	}
	return val, nil
}

func readInt32(r io.Reader) (int32, error) {
	var val int32
	if err := binary.Read(r, binary.BigEndian, &val); err != nil {
		return 0, err
	}
	return val, nil
}

func readUint64(r io.Reader) (uint64, error) {
	var val uint64
	if err := binary.Read(r, binary.BigEndian, &val); err != nil {
		return 0, err
	}
	return val, nil
}

func writeUint16(w io.Writer, val uint16) error {
	return binary.Write(w, binary.BigEndian, val)
}

func writeInt16(w io.Writer, val int16) error {
	return binary.Write(w, binary.BigEndian, val)
}

func writeUint32(w io.Writer, val uint32) error {
	return binary.Write(w, binary.BigEndian, val)
}

func writeInt32(w io.Writer, val int32) error {
	return binary.Write(w, binary.BigEndian, val)
}

func writeUint64(w io.Writer, val uint64) error {
	return binary.Write(w, binary.BigEndian, val)
}

func readString(r io.Reader) (string, error) {
	length, err := readUint16(r)
	if err != nil {
		return "", err
	}
	if length == 0 {
		return "", nil
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return "", err
	}
	return string(buf), nil
}

func writeString(w io.Writer, value string) error {
	if err := writeUint16(w, uint16(len(value))); err != nil {
		return err
	}
	if len(value) == 0 {
		return nil
	}
	_, err := w.Write([]byte(value))
	return err
}

func readBytes(r io.Reader) ([]byte, error) {
	length, err := readUint32(r)
	if err != nil {
		return nil, err
	}
	if length == 0 {
		return []byte{}, nil
	}
	buf := make([]byte, length)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func writeBytes(w io.Writer, value []byte) error {
	if err := writeUint32(w, uint32(len(value))); err != nil {
		return err
	}
	if len(value) == 0 {
		return nil
	}
	_, err := w.Write(value)
	return err
}

func errorCodeFor(err error) uint16 {
	if err == nil {
		return errorNone
	}
	switch {
	case errors.Is(err, ErrTopicNotFound):
		return errorUnknownTopic
	case errors.Is(err, ErrTopicExists):
		return errorInvalidRequest
	case errors.Is(err, ErrGroupNotFound):
		return errorGroupNotFound
	case errors.Is(err, ErrUnknownMember):
		return errorUnknownMember
	case errors.Is(err, ErrInvalidGeneration):
		return errorInvalidGeneration
	case errors.Is(err, ErrRebalanceInProgress):
		return errorRebalanceInProgress
	case errors.Is(err, ErrGroupTopicMismatch):
		return errorInvalidRequest
	case errors.Is(err, ErrUnsupportedAssignor):
		return errorInvalidRequest
	case errors.Is(err, ErrInvalidSessionConfig):
		return errorInvalidRequest
	case errors.Is(err, ErrNoMembersToAssign):
		return errorInvalidRequest
	}
	if strings.Contains(err.Error(), "invalid partition") {
		return errorInvalidPartition
	}
	if strings.Contains(err.Error(), "invalid request") {
		return errorInvalidRequest
	}
	if strings.Contains(err.Error(), "group id required") {
		return errorInvalidRequest
	}
	if strings.Contains(err.Error(), "topic name required") {
		return errorInvalidRequest
	}
	return errorInternal
}

type AdmissionController struct {
	MaxInflightPerConn int64
	MaxInflightGlobal  int64
	MaxDiskLatency     time.Duration
	BaseThrottle       time.Duration
	MaxThrottle        time.Duration
	Metrics            *Metrics
}

func (a *AdmissionController) ShouldThrottle(connInflight int64) (bool, uint32) {
	if a == nil {
		return false, 0
	}
	if a.MaxInflightPerConn > 0 && connInflight > a.MaxInflightPerConn {
		return true, a.throttleForInflight(connInflight - a.MaxInflightPerConn)
	}
	if a.Metrics != nil && a.MaxInflightGlobal > 0 && a.Metrics.InflightAppends() > a.MaxInflightGlobal {
		return true, a.throttleForInflight(a.Metrics.InflightAppends() - a.MaxInflightGlobal)
	}
	if a.Metrics != nil && a.MaxDiskLatency > 0 {
		latency := a.Metrics.LastDiskLatency()
		if latency > a.MaxDiskLatency {
			return true, a.throttleForLatency(latency)
		}
	}
	return false, 0
}

func (a *AdmissionController) throttleForInflight(overage int64) uint32 {
	base := a.baseThrottle()
	throttle := base + time.Duration(overage)*base/2
	return a.clampThrottle(throttle)
}

func (a *AdmissionController) throttleForLatency(latency time.Duration) uint32 {
	base := a.baseThrottle()
	over := latency - a.MaxDiskLatency
	throttle := base + over/2
	return a.clampThrottle(throttle)
}

func (a *AdmissionController) baseThrottle() time.Duration {
	if a.BaseThrottle <= 0 {
		return 50 * time.Millisecond
	}
	return a.BaseThrottle
}

func (a *AdmissionController) clampThrottle(throttle time.Duration) uint32 {
	if throttle < 0 {
		throttle = 0
	}
	max := a.MaxThrottle
	if max <= 0 {
		max = time.Second
	}
	if throttle > max {
		throttle = max
	}
	return uint32(throttle / time.Millisecond)
}

func encodeRequestFrame(header RequestHeader, payload []byte) ([]byte, error) {
	headerBytes, err := encodeRequestHeader(header)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	if err := writeUint32(&buf, uint32(len(headerBytes))); err != nil {
		return nil, err
	}
	if _, err := buf.Write(headerBytes); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, uint32(len(payload))); err != nil {
		return nil, err
	}
	if _, err := buf.Write(payload); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeProduceRequestPayload(req ProduceRequest) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeString(&buf, req.Topic); err != nil {
		return nil, err
	}
	if err := writeInt32(&buf, req.Partition); err != nil {
		return nil, err
	}
	if err := writeInt16(&buf, req.Acks); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, uint32(len(req.Records))); err != nil {
		return nil, err
	}
	for _, record := range req.Records {
		if err := writeBytes(&buf, record); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

func encodeFetchRequestPayload(req FetchRequest) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeString(&buf, req.Topic); err != nil {
		return nil, err
	}
	if err := writeInt32(&buf, req.Partition); err != nil {
		return nil, err
	}
	if err := writeUint64(&buf, req.Offset); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, req.MaxBytes); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeCommitOffsetRequestPayload(req CommitOffsetRequest) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeString(&buf, req.GroupID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, req.Topic); err != nil {
		return nil, err
	}
	if err := writeInt32(&buf, req.Partition); err != nil {
		return nil, err
	}
	if err := writeUint64(&buf, req.Offset); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeFetchOffsetRequestPayload(req FetchOffsetRequest) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeString(&buf, req.GroupID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, req.Topic); err != nil {
		return nil, err
	}
	if err := writeInt32(&buf, req.Partition); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeHeartbeatRequestPayload(req HeartbeatRequest) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeString(&buf, req.GroupID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, req.MemberID); err != nil {
		return nil, err
	}
	if err := writeInt32(&buf, req.GenerationID); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeJoinGroupRequestPayload(req JoinGroupRequest) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeString(&buf, req.GroupID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, req.MemberID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, req.ClientID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, req.Topic); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, req.SessionTimeoutMs); err != nil {
		return nil, err
	}
	if err := writeUint32(&buf, req.HeartbeatIntervalMs); err != nil {
		return nil, err
	}
	if err := writeString(&buf, req.Assignor); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeSyncGroupRequestPayload(req SyncGroupRequest) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeString(&buf, req.GroupID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, req.MemberID); err != nil {
		return nil, err
	}
	if err := writeInt32(&buf, req.GenerationID); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeLeaveGroupRequestPayload(req LeaveGroupRequest) ([]byte, error) {
	var buf bytes.Buffer
	if err := writeString(&buf, req.GroupID); err != nil {
		return nil, err
	}
	if err := writeString(&buf, req.MemberID); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeProduceResponse(header ResponseHeader, payload []byte) (ProduceResponse, error) {
	reader := bytes.NewReader(payload)
	baseOffset, err := readUint64(reader)
	if err != nil {
		return ProduceResponse{}, err
	}
	errorCode, err := readUint16(reader)
	if err != nil {
		return ProduceResponse{}, err
	}
	throttleMs, err := readUint32(reader)
	if err != nil {
		return ProduceResponse{}, err
	}
	if reader.Len() != 0 {
		return ProduceResponse{}, errors.New("unexpected produce response payload data")
	}
	return ProduceResponse{
		Header:     header,
		BaseOffset: baseOffset,
		ErrorCode:  errorCode,
		ThrottleMs: throttleMs,
	}, nil
}

func decodeFetchResponse(header ResponseHeader, payload []byte) (FetchResponse, error) {
	reader := bytes.NewReader(payload)
	highWatermark, err := readUint64(reader)
	if err != nil {
		return FetchResponse{}, err
	}
	errorCode, err := readUint16(reader)
	if err != nil {
		return FetchResponse{}, err
	}
	count, err := readUint32(reader)
	if err != nil {
		return FetchResponse{}, err
	}
	records := make([][]byte, 0, count)
	for i := uint32(0); i < count; i++ {
		record, err := readBytes(reader)
		if err != nil {
			return FetchResponse{}, err
		}
		records = append(records, record)
	}
	if reader.Len() != 0 {
		return FetchResponse{}, errors.New("unexpected fetch response payload data")
	}
	return FetchResponse{
		Header:        header,
		Records:       records,
		HighWatermark: highWatermark,
		ErrorCode:     errorCode,
	}, nil
}

func decodeMetadataResponse(header ResponseHeader, payload []byte) (MetadataResponse, error) {
	reader := bytes.NewReader(payload)
	errorCode, err := readUint16(reader)
	if err != nil {
		return MetadataResponse{}, err
	}
	count, err := readUint32(reader)
	if err != nil {
		return MetadataResponse{}, err
	}
	topics := make([]TopicMetadata, 0, count)
	for i := uint32(0); i < count; i++ {
		name, err := readString(reader)
		if err != nil {
			return MetadataResponse{}, err
		}
		partitions, err := readInt32(reader)
		if err != nil {
			return MetadataResponse{}, err
		}
		topics = append(topics, TopicMetadata{
			Name:           name,
			PartitionCount: int(partitions),
		})
	}
	if reader.Len() != 0 {
		return MetadataResponse{}, errors.New("unexpected metadata response payload data")
	}
	return MetadataResponse{
		Header:    header,
		Topics:    topics,
		ErrorCode: errorCode,
	}, nil
}

func decodeHeartbeatResponse(header ResponseHeader, payload []byte) (HeartbeatResponse, error) {
	reader := bytes.NewReader(payload)
	errorCode, err := readUint16(reader)
	if err != nil {
		return HeartbeatResponse{}, err
	}
	if reader.Len() != 0 {
		return HeartbeatResponse{}, errors.New("unexpected heartbeat response payload data")
	}
	return HeartbeatResponse{Header: header, ErrorCode: errorCode}, nil
}

func decodeJoinGroupResponse(header ResponseHeader, payload []byte) (JoinGroupResponse, error) {
	reader := bytes.NewReader(payload)
	errorCode, err := readUint16(reader)
	if err != nil {
		return JoinGroupResponse{}, err
	}
	generationID, err := readInt32(reader)
	if err != nil {
		return JoinGroupResponse{}, err
	}
	leaderID, err := readString(reader)
	if err != nil {
		return JoinGroupResponse{}, err
	}
	memberID, err := readString(reader)
	if err != nil {
		return JoinGroupResponse{}, err
	}
	count, err := readUint32(reader)
	if err != nil {
		return JoinGroupResponse{}, err
	}
	members := make([]GroupMemberInfo, 0, count)
	for i := uint32(0); i < count; i++ {
		mID, err := readString(reader)
		if err != nil {
			return JoinGroupResponse{}, err
		}
		clientID, err := readString(reader)
		if err != nil {
			return JoinGroupResponse{}, err
		}
		members = append(members, GroupMemberInfo{
			MemberID: mID,
			ClientID: clientID,
		})
	}
	if reader.Len() != 0 {
		return JoinGroupResponse{}, errors.New("unexpected join group response payload data")
	}
	return JoinGroupResponse{
		Header:       header,
		ErrorCode:    errorCode,
		GenerationID: generationID,
		LeaderID:     leaderID,
		MemberID:     memberID,
		Members:      members,
	}, nil
}

func decodeSyncGroupResponse(header ResponseHeader, payload []byte) (SyncGroupResponse, error) {
	reader := bytes.NewReader(payload)
	errorCode, err := readUint16(reader)
	if err != nil {
		return SyncGroupResponse{}, err
	}
	generationID, err := readInt32(reader)
	if err != nil {
		return SyncGroupResponse{}, err
	}
	topic, err := readString(reader)
	if err != nil {
		return SyncGroupResponse{}, err
	}
	count, err := readUint32(reader)
	if err != nil {
		return SyncGroupResponse{}, err
	}
	partitions := make([]int32, 0, count)
	for i := uint32(0); i < count; i++ {
		partition, err := readInt32(reader)
		if err != nil {
			return SyncGroupResponse{}, err
		}
		partitions = append(partitions, partition)
	}
	if reader.Len() != 0 {
		return SyncGroupResponse{}, errors.New("unexpected sync group response payload data")
	}
	return SyncGroupResponse{
		Header:       header,
		ErrorCode:    errorCode,
		GenerationID: generationID,
		Topic:        topic,
		Partitions:   partitions,
	}, nil
}

func decodeLeaveGroupResponse(header ResponseHeader, payload []byte) (LeaveGroupResponse, error) {
	reader := bytes.NewReader(payload)
	errorCode, err := readUint16(reader)
	if err != nil {
		return LeaveGroupResponse{}, err
	}
	if reader.Len() != 0 {
		return LeaveGroupResponse{}, errors.New("unexpected leave group response payload data")
	}
	return LeaveGroupResponse{
		Header:    header,
		ErrorCode: errorCode,
	}, nil
}

func decodeCommitOffsetResponse(header ResponseHeader, payload []byte) (CommitOffsetResponse, error) {
	reader := bytes.NewReader(payload)
	errorCode, err := readUint16(reader)
	if err != nil {
		return CommitOffsetResponse{}, err
	}
	if reader.Len() != 0 {
		return CommitOffsetResponse{}, errors.New("unexpected commit offset response payload data")
	}
	return CommitOffsetResponse{Header: header, ErrorCode: errorCode}, nil
}

func decodeFetchOffsetResponse(header ResponseHeader, payload []byte) (FetchOffsetResponse, error) {
	reader := bytes.NewReader(payload)
	offset, err := readUint64(reader)
	if err != nil {
		return FetchOffsetResponse{}, err
	}
	errorCode, err := readUint16(reader)
	if err != nil {
		return FetchOffsetResponse{}, err
	}
	if reader.Len() != 0 {
		return FetchOffsetResponse{}, errors.New("unexpected fetch offset response payload data")
	}
	return FetchOffsetResponse{Header: header, Offset: offset, ErrorCode: errorCode}, nil
}
