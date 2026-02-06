package broker

import (
	"fmt"
	"strings"
	"time"

	"logstream/storage"
)

type PartitionManager struct {
	storage  *storage.Storage
	metadata *MetadataStore
	offsets  *OffsetStore
	metrics  *Metrics
	baseDir  string
}

func NewPartitionManager(storage *storage.Storage, metadata *MetadataStore, offsets *OffsetStore, metrics *Metrics, baseDir string) *PartitionManager {
	return &PartitionManager{
		storage:  storage,
		metadata: metadata,
		offsets:  offsets,
		metrics:  metrics,
		baseDir:  baseDir,
	}
}

func PartitionName(topic string, partition int) string {
	return fmt.Sprintf("%s-%d", topic, partition)
}

func (p *PartitionManager) CreateTopic(name string, partitions int, cfg TopicConfig) (TopicMetadata, error) {
	meta, err := p.metadata.CreateTopic(name, partitions, cfg, p.baseDir)
	if err != nil {
		return TopicMetadata{}, err
	}
	for _, part := range meta.Partitions {
		if _, _, err := p.storage.Fetch(part.Name, 0, 1); err != nil {
			return TopicMetadata{}, err
		}
	}
	return meta, nil
}

func (p *PartitionManager) ListTopics() []TopicMetadata {
	return p.metadata.ListTopics()
}

func (p *PartitionManager) DescribeTopic(name string) (TopicMetadata, error) {
	return p.metadata.DescribeTopic(name)
}

func (p *PartitionManager) Produce(topic string, partition int, records [][]byte) (uint64, error) {
	partitionName := PartitionName(topic, partition)
	p.metrics.IncInflightAppends()
	defer p.metrics.DecInflightAppends()
	start := time.Now()
	offset, err := p.storage.Append(partitionName, records)
	p.metrics.ObserveDiskLatency(time.Since(start))
	return offset, err
}

func (p *PartitionManager) Fetch(topic string, partition int, offset uint64, maxBytes int64) ([]storage.Record, uint64, error) {
	partitionName := PartitionName(topic, partition)
	start := time.Now()
	records, nextOffset, err := p.storage.Fetch(partitionName, offset, maxBytes)
	p.metrics.ObserveDiskLatency(time.Since(start))
	return records, nextOffset, err
}

func (p *PartitionManager) ValidatePartition(topic string, partition int) error {
	meta, err := p.metadata.DescribeTopic(topic)
	if err != nil {
		return err
	}
	if partition < 0 || partition >= meta.PartitionCount {
		return fmt.Errorf("invalid partition %d for topic %s", partition, topic)
	}
	return nil
}

func (p *PartitionManager) ValidateTopic(topic string) error {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return fmt.Errorf("topic name required")
	}
	_, err := p.metadata.DescribeTopic(topic)
	return err
}

func (p *PartitionManager) CommitOffset(groupID, topic string, partition int, offset uint64) error {
	if groupID == "" {
		return fmt.Errorf("group id required")
	}
	if err := p.ValidatePartition(topic, partition); err != nil {
		return err
	}
	return p.offsets.Commit(groupID, topic, partition, offset)
}

func (p *PartitionManager) FetchCommittedOffset(groupID, topic string, partition int) (uint64, bool, error) {
	if groupID == "" {
		return 0, false, fmt.Errorf("group id required")
	}
	if err := p.ValidatePartition(topic, partition); err != nil {
		return 0, false, err
	}
	offset, ok := p.offsets.Fetch(groupID, topic, partition)
	return offset, ok, nil
}
