package broker

import (
	"errors"
	"testing"
	"time"

	"logstream/storage"
)

func TestGroupCoordinatorMemberChurn(t *testing.T) {
	manager := newTestPartitionManager(t, "logs", 4)
	coordinator := NewGroupCoordinator(manager)

	join1, err := coordinator.JoinGroup(JoinGroupRequest{
		GroupID:             "group-a",
		Topic:               "logs",
		ClientID:            "consumer-1",
		SessionTimeoutMs:    1000,
		HeartbeatIntervalMs: 250,
		Assignor:            "round_robin",
	})
	if err != nil {
		t.Fatalf("join member 1: %v", err)
	}
	join2, err := coordinator.JoinGroup(JoinGroupRequest{
		GroupID:             "group-a",
		Topic:               "logs",
		ClientID:            "consumer-2",
		SessionTimeoutMs:    1000,
		HeartbeatIntervalMs: 250,
		Assignor:            "round_robin",
	})
	if err != nil {
		t.Fatalf("join member 2: %v", err)
	}
	if join1.GenerationID != join2.GenerationID {
		t.Fatalf("expected same generation, got %d and %d", join1.GenerationID, join2.GenerationID)
	}

	gen := join2.GenerationID
	sync1, err := coordinator.SyncGroup(SyncGroupRequest{
		GroupID:      "group-a",
		MemberID:     join1.MemberID,
		GenerationID: gen,
	})
	if err != nil {
		t.Fatalf("sync member 1: %v", err)
	}
	sync2, err := coordinator.SyncGroup(SyncGroupRequest{
		GroupID:      "group-a",
		MemberID:     join2.MemberID,
		GenerationID: gen,
	})
	if err != nil {
		t.Fatalf("sync member 2: %v", err)
	}

	assertUniqueAssignments(t, 4, map[string][]int32{
		join1.MemberID: sync1.Partitions,
		join2.MemberID: sync2.Partitions,
	})

	_, err = coordinator.LeaveGroup(LeaveGroupRequest{
		GroupID:  "group-a",
		MemberID: join2.MemberID,
	})
	if err != nil {
		t.Fatalf("leave member 2: %v", err)
	}

	rejoin1, err := coordinator.JoinGroup(JoinGroupRequest{
		GroupID:             "group-a",
		Topic:               "logs",
		MemberID:            join1.MemberID,
		ClientID:            "consumer-1",
		SessionTimeoutMs:    1000,
		HeartbeatIntervalMs: 250,
		Assignor:            "round_robin",
	})
	if err != nil {
		t.Fatalf("rejoin member 1: %v", err)
	}
	sync1, err = coordinator.SyncGroup(SyncGroupRequest{
		GroupID:      "group-a",
		MemberID:     join1.MemberID,
		GenerationID: rejoin1.GenerationID,
	})
	if err != nil {
		t.Fatalf("resync member 1: %v", err)
	}
	if len(sync1.Partitions) != 4 {
		t.Fatalf("expected all partitions after rebalance, got %d", len(sync1.Partitions))
	}
	assertUniqueAssignments(t, 4, map[string][]int32{
		join1.MemberID: sync1.Partitions,
	})
}

func TestGroupCoordinatorHeartbeatTimeout(t *testing.T) {
	manager := newTestPartitionManager(t, "logs", 2)
	coordinator := NewGroupCoordinator(manager)

	now := time.Now()
	coordinator.now = func() time.Time {
		return now
	}

	join, err := coordinator.JoinGroup(JoinGroupRequest{
		GroupID:             "group-b",
		Topic:               "logs",
		ClientID:            "consumer-1",
		SessionTimeoutMs:    200,
		HeartbeatIntervalMs: 50,
		Assignor:            "round_robin",
	})
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	_, err = coordinator.SyncGroup(SyncGroupRequest{
		GroupID:      "group-b",
		MemberID:     join.MemberID,
		GenerationID: join.GenerationID,
	})
	if err != nil {
		t.Fatalf("sync: %v", err)
	}

	now = now.Add(500 * time.Millisecond)
	coordinator.ReapStaleMembers()

	_, err = coordinator.Heartbeat(HeartbeatRequest{
		GroupID:      "group-b",
		MemberID:     join.MemberID,
		GenerationID: join.GenerationID,
	})
	if err == nil {
		t.Fatalf("expected heartbeat to fail after timeout")
	}
	if !errorsIs(err, ErrGroupNotFound, ErrUnknownMember) {
		t.Fatalf("unexpected error after timeout: %v", err)
	}
}

func TestGroupCoordinatorFencingOnRebalance(t *testing.T) {
	manager := newTestPartitionManager(t, "logs", 3)
	coordinator := NewGroupCoordinator(manager)

	join1, err := coordinator.JoinGroup(JoinGroupRequest{
		GroupID:             "group-c",
		Topic:               "logs",
		ClientID:            "consumer-1",
		SessionTimeoutMs:    1000,
		HeartbeatIntervalMs: 200,
		Assignor:            "round_robin",
	})
	if err != nil {
		t.Fatalf("join member 1: %v", err)
	}
	join2, err := coordinator.JoinGroup(JoinGroupRequest{
		GroupID:             "group-c",
		Topic:               "logs",
		ClientID:            "consumer-2",
		SessionTimeoutMs:    1000,
		HeartbeatIntervalMs: 200,
		Assignor:            "round_robin",
	})
	if err != nil {
		t.Fatalf("join member 2: %v", err)
	}
	_, err = coordinator.SyncGroup(SyncGroupRequest{
		GroupID:      "group-c",
		MemberID:     join1.MemberID,
		GenerationID: join2.GenerationID,
	})
	if err != nil {
		t.Fatalf("sync member 1: %v", err)
	}
	_, err = coordinator.SyncGroup(SyncGroupRequest{
		GroupID:      "group-c",
		MemberID:     join2.MemberID,
		GenerationID: join2.GenerationID,
	})
	if err != nil {
		t.Fatalf("sync member 2: %v", err)
	}

	_, err = coordinator.JoinGroup(JoinGroupRequest{
		GroupID:             "group-c",
		Topic:               "logs",
		ClientID:            "consumer-3",
		SessionTimeoutMs:    1000,
		HeartbeatIntervalMs: 200,
		Assignor:            "round_robin",
	})
	if err != nil {
		t.Fatalf("join member 3: %v", err)
	}

	_, err = coordinator.Heartbeat(HeartbeatRequest{
		GroupID:      "group-c",
		MemberID:     join1.MemberID,
		GenerationID: join1.GenerationID,
	})
	if err == nil || !errorsIs(err, ErrInvalidGeneration, ErrRebalanceInProgress) {
		t.Fatalf("expected fenced heartbeat error, got %v", err)
	}
}

func newTestPartitionManager(t *testing.T, topic string, partitions int) *PartitionManager {
	t.Helper()
	dir := t.TempDir()
	store, err := storage.Open(storage.Config{DataDir: dir})
	if err != nil {
		t.Fatalf("open storage: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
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
	if _, err := manager.CreateTopic(topic, partitions, TopicConfig{}); err != nil {
		t.Fatalf("create topic: %v", err)
	}
	return manager
}

func assertUniqueAssignments(t *testing.T, partitions int, assignments map[string][]int32) {
	t.Helper()
	seen := make(map[int32]string, partitions)
	for memberID, parts := range assignments {
		for _, partition := range parts {
			if prev, ok := seen[partition]; ok {
				t.Fatalf("partition %d assigned to %s and %s", partition, prev, memberID)
			}
			seen[partition] = memberID
		}
	}
	if len(seen) != partitions {
		t.Fatalf("expected %d partitions assigned, got %d", partitions, len(seen))
	}
}

func errorsIs(err error, targets ...error) bool {
	for _, target := range targets {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}
