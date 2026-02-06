package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

var (
	ErrTopicExists   = errors.New("topic already exists")
	ErrTopicNotFound = errors.New("topic not found")
)

type MetadataStore struct {
	path   string
	mu     sync.RWMutex
	topics map[string]TopicMetadata
}

type metadataSnapshot struct {
	Topics map[string]TopicMetadata `json:"topics"`
}

func OpenMetadataStore(dir string) (*MetadataStore, error) {
	path := filepath.Join(dir, "metadata.json")
	store := &MetadataStore{
		path:   path,
		topics: make(map[string]TopicMetadata),
	}
	if err := store.load(); err != nil {
		return nil, err
	}
	return store, nil
}

func (m *MetadataStore) load() error {
	data, err := os.ReadFile(m.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var snapshot metadataSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return err
	}
	if snapshot.Topics == nil {
		snapshot.Topics = make(map[string]TopicMetadata)
	}
	m.topics = snapshot.Topics
	return nil
}

func (m *MetadataStore) save() error {
	snapshot := metadataSnapshot{Topics: m.topics}
	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	tmpPath := fmt.Sprintf("%s.tmp", m.path)
	if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmpPath, m.path)
}

func (m *MetadataStore) CreateTopic(name string, partitions int, cfg TopicConfig, basePath string) (TopicMetadata, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.topics[name]; ok {
		return TopicMetadata{}, ErrTopicExists
	}
	if partitions <= 0 {
		return TopicMetadata{}, fmt.Errorf("partitions must be > 0")
	}
	meta := TopicMetadata{
		Name:           name,
		PartitionCount: partitions,
		Config:         cfg,
		Partitions:     make([]PartitionMetadata, 0, partitions),
	}
	for i := 0; i < partitions; i++ {
		partitionName := PartitionName(name, i)
		meta.Partitions = append(meta.Partitions, PartitionMetadata{
			ID:   i,
			Name: partitionName,
			Path: filepath.Join(basePath, partitionName),
		})
	}
	m.topics[name] = meta
	if err := m.save(); err != nil {
		return TopicMetadata{}, err
	}
	return meta, nil
}

func (m *MetadataStore) ListTopics() []TopicMetadata {
	m.mu.RLock()
	defer m.mu.RUnlock()
	result := make([]TopicMetadata, 0, len(m.topics))
	for _, topic := range m.topics {
		result = append(result, topic)
	}
	return result
}

func (m *MetadataStore) DescribeTopic(name string) (TopicMetadata, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	topic, ok := m.topics[name]
	if !ok {
		return TopicMetadata{}, ErrTopicNotFound
	}
	return topic, nil
}
