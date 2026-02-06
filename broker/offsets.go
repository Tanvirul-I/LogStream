package broker

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
)

type OffsetStore struct {
	path    string
	mu      sync.RWMutex
	offsets map[string]map[string]map[string]uint64
}

type offsetSnapshot struct {
	Offsets map[string]map[string]map[string]uint64 `json:"offsets"`
}

func OpenOffsetStore(dir string) (*OffsetStore, error) {
	path := filepath.Join(dir, "offsets.json")
	store := &OffsetStore{
		path:    path,
		offsets: make(map[string]map[string]map[string]uint64),
	}
	if err := store.load(); err != nil {
		return nil, err
	}
	return store, nil
}

func (o *OffsetStore) load() error {
	data, err := os.ReadFile(o.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var snapshot offsetSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return err
	}
	if snapshot.Offsets == nil {
		snapshot.Offsets = make(map[string]map[string]map[string]uint64)
	}
	o.offsets = snapshot.Offsets
	return nil
}

func (o *OffsetStore) save() error {
	snapshot := offsetSnapshot{Offsets: o.offsets}
	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := fmt.Sprintf("%s.tmp", o.path)
	if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmpPath, o.path)
}

func (o *OffsetStore) Commit(groupID, topic string, partition int, offset uint64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	groupOffsets, ok := o.offsets[groupID]
	if !ok {
		groupOffsets = make(map[string]map[string]uint64)
		o.offsets[groupID] = groupOffsets
	}
	topicOffsets, ok := groupOffsets[topic]
	if !ok {
		topicOffsets = make(map[string]uint64)
		groupOffsets[topic] = topicOffsets
	}
	topicOffsets[strconv.Itoa(partition)] = offset
	return o.save()
}

func (o *OffsetStore) Fetch(groupID, topic string, partition int) (uint64, bool) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	groupOffsets, ok := o.offsets[groupID]
	if !ok {
		return 0, false
	}
	topicOffsets, ok := groupOffsets[topic]
	if !ok {
		return 0, false
	}
	offset, ok := topicOffsets[strconv.Itoa(partition)]
	return offset, ok
}
