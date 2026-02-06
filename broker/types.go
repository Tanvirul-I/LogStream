package broker

import "time"

type TopicConfig struct {
	RetentionMaxAge   time.Duration `json:"retention_max_age"`
	RetentionMaxBytes int64         `json:"retention_max_bytes"`
}

type PartitionMetadata struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
	Path string `json:"path"`
}

type TopicMetadata struct {
	Name           string              `json:"name"`
	PartitionCount int                 `json:"partition_count"`
	Config         TopicConfig         `json:"config"`
	Partitions     []PartitionMetadata `json:"partitions"`
}
