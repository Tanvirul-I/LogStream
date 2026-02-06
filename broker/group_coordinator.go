package broker

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	groupStateEmpty       = "empty"
	groupStateRebalancing = "rebalancing"
	groupStateStable      = "stable"
)

var (
	ErrGroupNotFound        = errors.New("group not found")
	ErrUnknownMember        = errors.New("unknown member")
	ErrInvalidGeneration    = errors.New("invalid generation")
	ErrRebalanceInProgress  = errors.New("rebalance in progress")
	ErrGroupTopicMismatch   = errors.New("group topic mismatch")
	ErrUnsupportedAssignor  = errors.New("unsupported assignor")
	ErrNoMembersToAssign    = errors.New("no members to assign")
	ErrInvalidSessionConfig = errors.New("invalid session configuration")
)

type GroupCoordinator struct {
	manager  *PartitionManager
	mu       sync.Mutex
	groups   map[string]*consumerGroup
	now      func() time.Time
	memberID atomic.Uint64
}

type consumerGroup struct {
	id               string
	topic            string
	generation       int32
	state            string
	leaderID         string
	assignor         string
	members          map[string]*groupMember
	assignments      map[string][]int32
	sessionTimeout   time.Duration
	heartbeatTimeout time.Duration
}

type groupMember struct {
	id               string
	clientID         string
	joinSeq          uint64
	lastHeartbeat    time.Time
	sessionTimeout   time.Duration
	syncedGeneration int32
}

func NewGroupCoordinator(manager *PartitionManager) *GroupCoordinator {
	return &GroupCoordinator{
		manager: manager,
		groups:  make(map[string]*consumerGroup),
		now:     time.Now,
	}
}

func (c *GroupCoordinator) JoinGroup(req JoinGroupRequest) (JoinGroupResponse, error) {
	if req.GroupID == "" || req.Topic == "" {
		return JoinGroupResponse{}, fmt.Errorf("invalid request")
	}
	if req.SessionTimeoutMs == 0 || req.HeartbeatIntervalMs == 0 {
		return JoinGroupResponse{}, ErrInvalidSessionConfig
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	group := c.groups[req.GroupID]
	if group == nil {
		group = &consumerGroup{
			id:      req.GroupID,
			topic:   req.Topic,
			state:   groupStateEmpty,
			members: make(map[string]*groupMember),
		}
		c.groups[req.GroupID] = group
	}
	if group.topic != req.Topic {
		return JoinGroupResponse{}, ErrGroupTopicMismatch
	}
	if group.assignor == "" && req.Assignor != "" {
		group.assignor = req.Assignor
	}
	if group.assignor == "" {
		group.assignor = "round_robin"
	}
	if group.state == groupStateStable || group.state == groupStateEmpty {
		group.startRebalance()
	}

	memberID := req.MemberID
	var joinSeq uint64
	if memberID == "" {
		memberID, joinSeq = c.nextMemberID(req.ClientID)
	}
	member := group.members[memberID]
	if member == nil {
		if joinSeq == 0 {
			joinSeq = c.memberID.Add(1)
		}
		member = &groupMember{
			id:       memberID,
			clientID: req.ClientID,
			joinSeq:  joinSeq,
		}
		group.members[memberID] = member
	}
	member.clientID = req.ClientID
	member.lastHeartbeat = c.now()
	member.sessionTimeout = time.Duration(req.SessionTimeoutMs) * time.Millisecond
	member.syncedGeneration = 0

	if group.leaderID == "" {
		group.leaderID = memberID
	}
	members := group.memberInfos()
	return JoinGroupResponse{
		Header:       ResponseHeader{},
		ErrorCode:    errorNone,
		GenerationID: group.generation,
		LeaderID:     group.leaderID,
		MemberID:     memberID,
		Members:      members,
	}, nil
}

func (c *GroupCoordinator) SyncGroup(req SyncGroupRequest) (SyncGroupResponse, error) {
	if req.GroupID == "" || req.MemberID == "" {
		return SyncGroupResponse{}, fmt.Errorf("invalid request")
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	group := c.groups[req.GroupID]
	if group == nil {
		return SyncGroupResponse{}, ErrGroupNotFound
	}
	member := group.members[req.MemberID]
	if member == nil {
		return SyncGroupResponse{}, ErrUnknownMember
	}
	if req.GenerationID != group.generation {
		return SyncGroupResponse{}, ErrInvalidGeneration
	}
	if group.assignments == nil {
		assignments, err := c.assign(group)
		if err != nil {
			return SyncGroupResponse{}, err
		}
		group.assignments = assignments
	}
	member.syncedGeneration = group.generation
	if group.allMembersSynced() {
		group.state = groupStateStable
	}
	assignment := group.assignments[req.MemberID]
	return SyncGroupResponse{
		Header:       ResponseHeader{},
		ErrorCode:    errorNone,
		GenerationID: group.generation,
		Topic:        group.topic,
		Partitions:   assignment,
	}, nil
}

func (c *GroupCoordinator) LeaveGroup(req LeaveGroupRequest) (LeaveGroupResponse, error) {
	if req.GroupID == "" || req.MemberID == "" {
		return LeaveGroupResponse{}, fmt.Errorf("invalid request")
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	group := c.groups[req.GroupID]
	if group == nil {
		return LeaveGroupResponse{}, ErrGroupNotFound
	}
	if _, ok := group.members[req.MemberID]; !ok {
		return LeaveGroupResponse{}, ErrUnknownMember
	}
	delete(group.members, req.MemberID)
	if group.leaderID == req.MemberID {
		group.leaderID = group.pickLeader()
	}
	if len(group.members) == 0 {
		delete(c.groups, req.GroupID)
		return LeaveGroupResponse{ErrorCode: errorNone}, nil
	}
	group.startRebalance()
	return LeaveGroupResponse{ErrorCode: errorNone}, nil
}

func (c *GroupCoordinator) Heartbeat(req HeartbeatRequest) (HeartbeatResponse, error) {
	if req.GroupID == "" || req.MemberID == "" {
		return HeartbeatResponse{}, fmt.Errorf("invalid request")
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	group := c.groups[req.GroupID]
	if group == nil {
		return HeartbeatResponse{}, ErrGroupNotFound
	}
	member := group.members[req.MemberID]
	if member == nil {
		return HeartbeatResponse{}, ErrUnknownMember
	}
	if req.GenerationID != group.generation {
		return HeartbeatResponse{}, ErrInvalidGeneration
	}
	if group.state != groupStateStable {
		return HeartbeatResponse{}, ErrRebalanceInProgress
	}
	member.lastHeartbeat = c.now()
	return HeartbeatResponse{ErrorCode: errorNone}, nil
}

func (c *GroupCoordinator) ReapStaleMembers() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()
	for groupID, group := range c.groups {
		removed := false
		for memberID, member := range group.members {
			if member.sessionTimeout <= 0 {
				continue
			}
			if now.Sub(member.lastHeartbeat) > member.sessionTimeout {
				delete(group.members, memberID)
				if group.leaderID == memberID {
					group.leaderID = ""
				}
				removed = true
			}
		}
		if len(group.members) == 0 {
			delete(c.groups, groupID)
			continue
		}
		if removed {
			if group.leaderID == "" {
				group.leaderID = group.pickLeader()
			}
			group.startRebalance()
		}
	}
}

func (c *GroupCoordinator) nextMemberID(clientID string) (string, uint64) {
	seq := c.memberID.Add(1)
	if clientID == "" {
		return fmt.Sprintf("member-%d", seq), seq
	}
	return fmt.Sprintf("%s-%d", clientID, seq), seq
}

func (c *GroupCoordinator) assign(group *consumerGroup) (map[string][]int32, error) {
	meta, err := c.manager.DescribeTopic(group.topic)
	if err != nil {
		return nil, err
	}
	memberIDs := group.sortedMemberIDs()
	if len(memberIDs) == 0 {
		return nil, ErrNoMembersToAssign
	}
	assignments := make(map[string][]int32, len(memberIDs))
	for _, memberID := range memberIDs {
		assignments[memberID] = []int32{}
	}
	switch group.assignor {
	case "round_robin":
		for partition := 0; partition < meta.PartitionCount; partition++ {
			memberID := memberIDs[partition%len(memberIDs)]
			assignments[memberID] = append(assignments[memberID], int32(partition))
		}
	case "range":
		partsPerMember := meta.PartitionCount / len(memberIDs)
		extra := meta.PartitionCount % len(memberIDs)
		start := 0
		for i, memberID := range memberIDs {
			count := partsPerMember
			if i < extra {
				count++
			}
			for offset := 0; offset < count; offset++ {
				assignments[memberID] = append(assignments[memberID], int32(start+offset))
			}
			start += count
		}
	default:
		return nil, ErrUnsupportedAssignor
	}
	return assignments, nil
}

func (g *consumerGroup) startRebalance() {
	if g.state != groupStateRebalancing {
		if g.generation == 0 {
			g.generation = 1
		} else {
			g.generation++
		}
	}
	g.state = groupStateRebalancing
	g.assignments = nil
	for _, member := range g.members {
		member.syncedGeneration = 0
	}
}

func (g *consumerGroup) allMembersSynced() bool {
	if len(g.members) == 0 {
		return false
	}
	for _, member := range g.members {
		if member.syncedGeneration != g.generation {
			return false
		}
	}
	return true
}

func (g *consumerGroup) sortedMemberIDs() []string {
	memberIDs := make([]string, 0, len(g.members))
	for memberID := range g.members {
		memberIDs = append(memberIDs, memberID)
	}
	sort.Strings(memberIDs)
	return memberIDs
}

func (g *consumerGroup) pickLeader() string {
	if len(g.members) == 0 {
		return ""
	}
	var leader *groupMember
	for _, member := range g.members {
		if leader == nil || member.joinSeq < leader.joinSeq {
			leader = member
		}
	}
	if leader == nil {
		return ""
	}
	return leader.id
}

func (g *consumerGroup) memberInfos() []GroupMemberInfo {
	members := make([]GroupMemberInfo, 0, len(g.members))
	for _, memberID := range g.sortedMemberIDs() {
		member := g.members[memberID]
		members = append(members, GroupMemberInfo{
			MemberID: member.id,
			ClientID: member.clientID,
		})
	}
	return members
}
