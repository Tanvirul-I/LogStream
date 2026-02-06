package broker

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"
)

type Server struct {
	addr      string
	logger    *slog.Logger
	manager   *PartitionManager
	metrics   *Metrics
	listener  net.Listener
	admission *AdmissionController
	groups    *GroupCoordinator
}

type ServerConfig struct {
	MaxInflightPerConn int64
	MaxInflightGlobal  int64
	MaxDiskLatency     time.Duration
	BaseThrottle       time.Duration
	MaxThrottle        time.Duration
}

func NewServer(addr string, manager *PartitionManager, metrics *Metrics, logger *slog.Logger, cfg ServerConfig) *Server {
	return &Server{
		addr:      addr,
		manager:   manager,
		metrics:   metrics,
		logger:    logger,
		admission: newAdmissionController(cfg, metrics),
		groups:    NewGroupCoordinator(manager),
	}
}

func newAdmissionController(cfg ServerConfig, metrics *Metrics) *AdmissionController {
	if cfg.MaxInflightPerConn == 0 && cfg.MaxInflightGlobal == 0 && cfg.MaxDiskLatency == 0 {
		return nil
	}
	return &AdmissionController{
		MaxInflightPerConn: cfg.MaxInflightPerConn,
		MaxInflightGlobal:  cfg.MaxInflightGlobal,
		MaxDiskLatency:     cfg.MaxDiskLatency,
		BaseThrottle:       cfg.BaseThrottle,
		MaxThrottle:        cfg.MaxThrottle,
		Metrics:            metrics,
	}
}

func (s *Server) Start() error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	return s.Serve(listener)
}

func (s *Server) Serve(listener net.Listener) error {
	s.listener = listener
	s.logger.Info("broker listening", "addr", listener.Addr().String())
	for {
		conn, err := listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		go s.handleConnection(conn)
	}
}

func (s *Server) handleConnection(conn net.Conn) {
	defer conn.Close()
	remoteAddr := conn.RemoteAddr().String()
	s.logger.Info("connection opened", "remote", remoteAddr)
	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	responses := make(chan []byte, 16)
	var wg sync.WaitGroup
	go func() {
		for resp := range responses {
			if _, err := writer.Write(resp); err != nil {
				s.logger.Warn("failed to write frame", "remote", remoteAddr, "error", err)
				return
			}
			if err := writer.Flush(); err != nil {
				s.logger.Warn("failed to flush", "remote", remoteAddr, "error", err)
				return
			}
		}
	}()
	connLimiter := newConnLimiter(s.admission)

	for {
		header, payload, err := readFrame(reader)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				s.logger.Warn("failed to read frame", "remote", remoteAddr, "error", err)
			}
			break
		}
		s.metrics.AddBytesIn(int64(len(payload)))
		wg.Add(1)
		go func(header RequestHeader, payload []byte) {
			defer wg.Done()
			responseBytes := s.handleFrame(header, payload, connLimiter)
			if responseBytes == nil {
				return
			}
			s.metrics.AddBytesOut(int64(len(responseBytes)))
			responses <- responseBytes
		}(header, payload)
	}
	wg.Wait()
	close(responses)
}

func (s *Server) handleFrame(header RequestHeader, payload []byte, limiter *connLimiter) []byte {
	s.metrics.IncRequests()
	switch header.APIKey {
	case apiProduce:
		if limiter != nil && !limiter.TryAcquire() {
			return s.throttledResponse(header, apiProduce)
		}
		req, err := decodeProduceRequest(header, payload)
		if err != nil {
			if limiter != nil {
				limiter.Release()
			}
			return s.errorResponse(header, apiProduce, errorInvalidRequest)
		}
		return s.handleProduce(req, limiter)
	case apiFetch:
		req, err := decodeFetchRequest(header, payload)
		if err != nil {
			return s.errorResponse(header, apiFetch, errorInvalidRequest)
		}
		return s.handleFetch(req)
	case apiMetadata:
		return s.handleMetadata(header)
	case apiHeartbeat:
		req, err := decodeHeartbeatRequest(header, payload)
		if err != nil {
			return s.errorResponse(header, apiHeartbeat, errorInvalidRequest)
		}
		return s.handleHeartbeat(req)
	case apiJoinGroup:
		req, err := decodeJoinGroupRequest(header, payload)
		if err != nil {
			return s.errorResponse(header, apiJoinGroup, errorInvalidRequest)
		}
		return s.handleJoinGroup(req)
	case apiSyncGroup:
		req, err := decodeSyncGroupRequest(header, payload)
		if err != nil {
			return s.errorResponse(header, apiSyncGroup, errorInvalidRequest)
		}
		return s.handleSyncGroup(req)
	case apiLeaveGroup:
		req, err := decodeLeaveGroupRequest(header, payload)
		if err != nil {
			return s.errorResponse(header, apiLeaveGroup, errorInvalidRequest)
		}
		return s.handleLeaveGroup(req)
	case apiCommitOffset:
		req, err := decodeCommitOffsetRequest(header, payload)
		if err != nil {
			return s.errorResponse(header, apiCommitOffset, errorInvalidRequest)
		}
		return s.handleCommitOffset(req)
	case apiFetchOffset:
		req, err := decodeFetchOffsetRequest(header, payload)
		if err != nil {
			return s.errorResponse(header, apiFetchOffset, errorInvalidRequest)
		}
		return s.handleFetchOffset(req)
	default:
		return s.errorResponse(header, header.APIKey, errorInvalidRequest)
	}
}

func (s *Server) handleProduce(req ProduceRequest, limiter *connLimiter) []byte {
	if limiter != nil {
		defer limiter.Release()
	}
	if err := s.manager.ValidatePartition(req.Topic, int(req.Partition)); err != nil {
		return s.errorResponse(req.Header, apiProduce, errorCodeFor(err))
	}
	if throttled, throttleMs := s.shouldThrottle(limiter); throttled {
		return s.throttleProduceResponse(req.Header, throttleMs)
	}
	baseOffset, err := s.manager.Produce(req.Topic, int(req.Partition), req.Records)
	if err != nil {
		return s.errorResponse(req.Header, apiProduce, errorCodeFor(err))
	}
	resp := ProduceResponse{
		Header: ResponseHeader{
			APIKey:        apiProduce,
			Version:       req.Header.Version,
			CorrelationID: req.Header.CorrelationID,
		},
		BaseOffset: baseOffset,
		ErrorCode:  errorNone,
		ThrottleMs: 0,
	}
	payload, err := encodeProduceResponse(resp)
	return mustEncodeResponse(resp.Header, payload, err)
}

func (s *Server) handleFetch(req FetchRequest) []byte {
	if err := s.manager.ValidatePartition(req.Topic, int(req.Partition)); err != nil {
		return s.errorResponse(req.Header, apiFetch, errorCodeFor(err))
	}
	if req.MaxBytes <= 0 {
		req.MaxBytes = 1024 * 1024
	}
	records, nextOffset, err := s.manager.Fetch(req.Topic, int(req.Partition), req.Offset, int64(req.MaxBytes))
	if err != nil {
		return s.errorResponse(req.Header, apiFetch, errorCodeFor(err))
	}
	payloads := make([][]byte, 0, len(records))
	for _, record := range records {
		payloads = append(payloads, record.Data)
	}
	resp := FetchResponse{
		Header: ResponseHeader{
			APIKey:        apiFetch,
			Version:       req.Header.Version,
			CorrelationID: req.Header.CorrelationID,
		},
		Records:       payloads,
		HighWatermark: nextOffset,
		ErrorCode:     errorNone,
	}
	payload, err := encodeFetchResponse(resp)
	return mustEncodeResponse(resp.Header, payload, err)
}

func (s *Server) handleMetadata(header RequestHeader) []byte {
	topics := s.manager.ListTopics()
	resp := MetadataResponse{
		Header: ResponseHeader{
			APIKey:        apiMetadata,
			Version:       header.Version,
			CorrelationID: header.CorrelationID,
		},
		Topics:    topics,
		ErrorCode: errorNone,
	}
	payload, err := encodeMetadataResponse(resp)
	return mustEncodeResponse(resp.Header, payload, err)
}

func (s *Server) handleHeartbeat(req HeartbeatRequest) []byte {
	s.groups.ReapStaleMembers()
	resp := HeartbeatResponse{
		Header: ResponseHeader{
			APIKey:        apiHeartbeat,
			Version:       req.Header.Version,
			CorrelationID: req.Header.CorrelationID,
		},
	}
	reply, err := s.groups.Heartbeat(req)
	if err != nil {
		resp.ErrorCode = errorCodeFor(err)
	} else {
		resp.ErrorCode = reply.ErrorCode
	}
	payload, encodeErr := encodeHeartbeatResponse(resp)
	return mustEncodeResponse(resp.Header, payload, encodeErr)
}

func (s *Server) handleJoinGroup(req JoinGroupRequest) []byte {
	s.groups.ReapStaleMembers()
	resp := JoinGroupResponse{
		Header: ResponseHeader{
			APIKey:        apiJoinGroup,
			Version:       req.Header.Version,
			CorrelationID: req.Header.CorrelationID,
		},
	}
	reply, err := s.groups.JoinGroup(req)
	if err != nil {
		resp.ErrorCode = errorCodeFor(err)
	} else {
		resp.ErrorCode = reply.ErrorCode
		resp.GenerationID = reply.GenerationID
		resp.LeaderID = reply.LeaderID
		resp.MemberID = reply.MemberID
		resp.Members = reply.Members
	}
	payload, encodeErr := encodeJoinGroupResponse(resp)
	return mustEncodeResponse(resp.Header, payload, encodeErr)
}

func (s *Server) handleSyncGroup(req SyncGroupRequest) []byte {
	s.groups.ReapStaleMembers()
	resp := SyncGroupResponse{
		Header: ResponseHeader{
			APIKey:        apiSyncGroup,
			Version:       req.Header.Version,
			CorrelationID: req.Header.CorrelationID,
		},
	}
	reply, err := s.groups.SyncGroup(req)
	if err != nil {
		resp.ErrorCode = errorCodeFor(err)
	} else {
		resp.ErrorCode = reply.ErrorCode
		resp.GenerationID = reply.GenerationID
		resp.Topic = reply.Topic
		resp.Partitions = reply.Partitions
	}
	payload, encodeErr := encodeSyncGroupResponse(resp)
	return mustEncodeResponse(resp.Header, payload, encodeErr)
}

func (s *Server) handleLeaveGroup(req LeaveGroupRequest) []byte {
	s.groups.ReapStaleMembers()
	resp := LeaveGroupResponse{
		Header: ResponseHeader{
			APIKey:        apiLeaveGroup,
			Version:       req.Header.Version,
			CorrelationID: req.Header.CorrelationID,
		},
	}
	reply, err := s.groups.LeaveGroup(req)
	if err != nil {
		resp.ErrorCode = errorCodeFor(err)
	} else {
		resp.ErrorCode = reply.ErrorCode
	}
	payload, encodeErr := encodeLeaveGroupResponse(resp)
	return mustEncodeResponse(resp.Header, payload, encodeErr)
}

func (s *Server) handleCommitOffset(req CommitOffsetRequest) []byte {
	if err := s.manager.CommitOffset(req.GroupID, req.Topic, int(req.Partition), req.Offset); err != nil {
		return s.errorResponse(req.Header, apiCommitOffset, errorCodeFor(err))
	}
	resp := CommitOffsetResponse{
		Header: ResponseHeader{
			APIKey:        apiCommitOffset,
			Version:       req.Header.Version,
			CorrelationID: req.Header.CorrelationID,
		},
		ErrorCode: errorNone,
	}
	payload, err := encodeCommitOffsetResponse(resp)
	return mustEncodeResponse(resp.Header, payload, err)
}

func (s *Server) handleFetchOffset(req FetchOffsetRequest) []byte {
	offset, _, err := s.manager.FetchCommittedOffset(req.GroupID, req.Topic, int(req.Partition))
	if err != nil {
		return s.errorResponse(req.Header, apiFetchOffset, errorCodeFor(err))
	}
	resp := FetchOffsetResponse{
		Header: ResponseHeader{
			APIKey:        apiFetchOffset,
			Version:       req.Header.Version,
			CorrelationID: req.Header.CorrelationID,
		},
		Offset:    offset,
		ErrorCode: errorNone,
	}
	payload, err := encodeFetchOffsetResponse(resp)
	return mustEncodeResponse(resp.Header, payload, err)
}

func (s *Server) errorResponse(header RequestHeader, apiKey uint16, code uint16) []byte {
	respHeader := ResponseHeader{
		APIKey:        apiKey,
		Version:       header.Version,
		CorrelationID: header.CorrelationID,
	}
	switch apiKey {
	case apiProduce:
		resp := ProduceResponse{Header: respHeader, ErrorCode: code}
		payload, err := encodeProduceResponse(resp)
		return mustEncodeResponse(resp.Header, payload, err)
	case apiFetch:
		resp := FetchResponse{Header: respHeader, ErrorCode: code}
		payload, err := encodeFetchResponse(resp)
		return mustEncodeResponse(resp.Header, payload, err)
	case apiMetadata:
		resp := MetadataResponse{Header: respHeader, ErrorCode: code}
		payload, err := encodeMetadataResponse(resp)
		return mustEncodeResponse(resp.Header, payload, err)
	case apiHeartbeat:
		resp := HeartbeatResponse{Header: respHeader, ErrorCode: code}
		payload, err := encodeHeartbeatResponse(resp)
		return mustEncodeResponse(resp.Header, payload, err)
	case apiJoinGroup:
		resp := JoinGroupResponse{Header: respHeader, ErrorCode: code}
		payload, err := encodeJoinGroupResponse(resp)
		return mustEncodeResponse(resp.Header, payload, err)
	case apiSyncGroup:
		resp := SyncGroupResponse{Header: respHeader, ErrorCode: code}
		payload, err := encodeSyncGroupResponse(resp)
		return mustEncodeResponse(resp.Header, payload, err)
	case apiLeaveGroup:
		resp := LeaveGroupResponse{Header: respHeader, ErrorCode: code}
		payload, err := encodeLeaveGroupResponse(resp)
		return mustEncodeResponse(resp.Header, payload, err)
	case apiCommitOffset:
		resp := CommitOffsetResponse{Header: respHeader, ErrorCode: code}
		payload, err := encodeCommitOffsetResponse(resp)
		return mustEncodeResponse(resp.Header, payload, err)
	case apiFetchOffset:
		resp := FetchOffsetResponse{Header: respHeader, ErrorCode: code}
		payload, err := encodeFetchOffsetResponse(resp)
		return mustEncodeResponse(resp.Header, payload, err)
	default:
		resp := HeartbeatResponse{Header: respHeader, ErrorCode: code}
		payload, err := encodeHeartbeatResponse(resp)
		return mustEncodeResponse(resp.Header, payload, err)
	}
}

func (s *Server) throttledResponse(header RequestHeader, apiKey uint16) []byte {
	throttleMs := uint32(50)
	if s.admission != nil {
		throttleMs = s.admission.clampThrottle(50 * time.Millisecond)
	}
	respHeader := ResponseHeader{
		APIKey:        apiKey,
		Version:       header.Version,
		CorrelationID: header.CorrelationID,
	}
	if apiKey == apiProduce {
		resp := ProduceResponse{
			Header:     respHeader,
			ErrorCode:  errorThrottled,
			ThrottleMs: throttleMs,
		}
		payload, err := encodeProduceResponse(resp)
		return mustEncodeResponse(resp.Header, payload, err)
	}
	resp := FetchResponse{
		Header:    respHeader,
		ErrorCode: errorThrottled,
	}
	payload, err := encodeFetchResponse(resp)
	return mustEncodeResponse(resp.Header, payload, err)
}

func (s *Server) shouldThrottle(limiter *connLimiter) (bool, uint32) {
	if s.admission == nil {
		return false, 0
	}
	return s.admission.ShouldThrottle(limiter.Inflight())
}

func (s *Server) throttleProduceResponse(header RequestHeader, throttleMs uint32) []byte {
	resp := ProduceResponse{
		Header: ResponseHeader{
			APIKey:        apiProduce,
			Version:       header.Version,
			CorrelationID: header.CorrelationID,
		},
		ErrorCode:  errorThrottled,
		ThrottleMs: throttleMs,
	}
	payload, err := encodeProduceResponse(resp)
	return mustEncodeResponse(resp.Header, payload, err)
}

func mustEncodeResponse(header ResponseHeader, payload []byte, err error) []byte {
	if err != nil {
		payload = []byte{}
	}
	frame, frameErr := encodeResponseFrame(header, payload)
	if frameErr != nil {
		return nil
	}
	return frame
}

func encodeResponseFrame(header ResponseHeader, payload []byte) ([]byte, error) {
	headerBytes, err := encodeResponseHeader(header)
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
