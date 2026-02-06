package broker

import (
	"bufio"
	"net"
	"testing"
	"time"
)

func TestGroupAssignmentsEndToEnd(t *testing.T) {
	manager := newTestPartitionManager(t, "logs", 6)
	metrics := NewMetrics()
	server := NewServer("", manager, metrics, testLogger(), ServerConfig{})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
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

	clients := make([]*groupTestClient, 0, 3)
	for i := 0; i < 3; i++ {
		client, err := newGroupTestClient(listener.Addr().String(), "consumer-"+string(rune('a'+i)))
		if err != nil {
			t.Fatalf("client %d: %v", i, err)
		}
		clients = append(clients, client)
		t.Cleanup(func() {
			_ = client.Close()
		})
	}

	members := make([]JoinGroupResponse, 0, len(clients))
	for _, client := range clients {
		join, err := client.JoinGroup("group-e2e", "logs", "", "round_robin")
		if err != nil {
			t.Fatalf("join: %v", err)
		}
		if join.ErrorCode != errorNone {
			t.Fatalf("join error code: %d", join.ErrorCode)
		}
		members = append(members, join)
	}
	generation := members[0].GenerationID
	for _, member := range members {
		if member.GenerationID != generation {
			t.Fatalf("expected same generation, got %d and %d", generation, member.GenerationID)
		}
	}

	assignments := make(map[string][]int32)
	for idx, member := range members {
		resp, err := clients[idx].SyncGroup("group-e2e", member.MemberID, generation)
		if err != nil {
			t.Fatalf("sync: %v", err)
		}
		if resp.ErrorCode != errorNone {
			t.Fatalf("sync error code: %d", resp.ErrorCode)
		}
		assignments[member.MemberID] = resp.Partitions
	}
	assertUniqueAssignments(t, 6, assignments)

	newClient, err := newGroupTestClient(listener.Addr().String(), "consumer-d")
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	t.Cleanup(func() {
		_ = newClient.Close()
	})
	joinNew, err := newClient.JoinGroup("group-e2e", "logs", "", "round_robin")
	if err != nil {
		t.Fatalf("join new: %v", err)
	}

	rejoiners := append(members, joinNew)
	for i, member := range rejoiners {
		client := newClient
		if i < len(clients) {
			client = clients[i]
		}
		join, err := client.JoinGroup("group-e2e", "logs", member.MemberID, "round_robin")
		if err != nil {
			t.Fatalf("rejoin: %v", err)
		}
		rejoiners[i] = join
	}
	generation = rejoiners[0].GenerationID
	assignments = make(map[string][]int32)
	for i, member := range rejoiners {
		client := newClient
		if i < len(clients) {
			client = clients[i]
		}
		resp, err := client.SyncGroup("group-e2e", member.MemberID, generation)
		if err != nil {
			t.Fatalf("resync: %v", err)
		}
		if resp.ErrorCode != errorNone {
			t.Fatalf("resync error code: %d", resp.ErrorCode)
		}
		assignments[member.MemberID] = resp.Partitions
	}
	assertUniqueAssignments(t, 6, assignments)

	if _, err := clients[0].LeaveGroup("group-e2e", members[0].MemberID); err != nil {
		t.Fatalf("leave: %v", err)
	}
	survivors := rejoiners[1:]
	for i, member := range survivors {
		client := newClient
		if i < len(clients)-1 {
			client = clients[i+1]
		}
		join, err := client.JoinGroup("group-e2e", "logs", member.MemberID, "round_robin")
		if err != nil {
			t.Fatalf("rejoin after leave: %v", err)
		}
		survivors[i] = join
	}
	generation = survivors[0].GenerationID
	assignments = make(map[string][]int32)
	for i, member := range survivors {
		client := newClient
		if i < len(clients)-1 {
			client = clients[i+1]
		}
		resp, err := client.SyncGroup("group-e2e", member.MemberID, generation)
		if err != nil {
			t.Fatalf("sync after leave: %v", err)
		}
		if resp.ErrorCode != errorNone {
			t.Fatalf("sync after leave error code: %d", resp.ErrorCode)
		}
		assignments[member.MemberID] = resp.Partitions
	}
	assertUniqueAssignments(t, 6, assignments)
}

type groupTestClient struct {
	conn        net.Conn
	reader      *bufio.Reader
	writer      *bufio.Writer
	clientID    string
	correlation uint32
}

func newGroupTestClient(addr, clientID string) (*groupTestClient, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &groupTestClient{
		conn:     conn,
		reader:   bufio.NewReader(conn),
		writer:   bufio.NewWriter(conn),
		clientID: clientID,
	}, nil
}

func (c *groupTestClient) Close() error {
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func (c *groupTestClient) JoinGroup(groupID, topic, memberID, assignor string) (JoinGroupResponse, error) {
	header := c.nextHeader(apiJoinGroup)
	payload, err := encodeJoinGroupRequestPayload(JoinGroupRequest{
		Header:              header,
		GroupID:             groupID,
		MemberID:            memberID,
		ClientID:            c.clientID,
		Topic:               topic,
		SessionTimeoutMs:    1000,
		HeartbeatIntervalMs: 250,
		Assignor:            assignor,
	})
	if err != nil {
		return JoinGroupResponse{}, err
	}
	respHeader, respPayload, err := c.request(header, payload)
	if err != nil {
		return JoinGroupResponse{}, err
	}
	return decodeJoinGroupResponse(respHeader, respPayload)
}

func (c *groupTestClient) SyncGroup(groupID, memberID string, generationID int32) (SyncGroupResponse, error) {
	header := c.nextHeader(apiSyncGroup)
	payload, err := encodeSyncGroupRequestPayload(SyncGroupRequest{
		Header:       header,
		GroupID:      groupID,
		MemberID:     memberID,
		GenerationID: generationID,
	})
	if err != nil {
		return SyncGroupResponse{}, err
	}
	respHeader, respPayload, err := c.request(header, payload)
	if err != nil {
		return SyncGroupResponse{}, err
	}
	return decodeSyncGroupResponse(respHeader, respPayload)
}

func (c *groupTestClient) LeaveGroup(groupID, memberID string) (LeaveGroupResponse, error) {
	header := c.nextHeader(apiLeaveGroup)
	payload, err := encodeLeaveGroupRequestPayload(LeaveGroupRequest{
		Header:   header,
		GroupID:  groupID,
		MemberID: memberID,
	})
	if err != nil {
		return LeaveGroupResponse{}, err
	}
	respHeader, respPayload, err := c.request(header, payload)
	if err != nil {
		return LeaveGroupResponse{}, err
	}
	return decodeLeaveGroupResponse(respHeader, respPayload)
}

func (c *groupTestClient) nextHeader(apiKey uint16) RequestHeader {
	c.correlation++
	return RequestHeader{
		APIKey:        apiKey,
		Version:       1,
		CorrelationID: c.correlation,
		ClientID:      c.clientID,
	}
}

func (c *groupTestClient) request(header RequestHeader, payload []byte) (ResponseHeader, []byte, error) {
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
