package storage

import (
	"fmt"
	"os"
	"sync"
)

type Storage struct {
	cfg        Config
	partitions map[string]*partition
	mu         sync.Mutex
}

func Open(cfg Config) (*Storage, error) {
	cfg = cfg.withDefaults()
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("data dir required")
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	return &Storage{
		cfg:        cfg,
		partitions: make(map[string]*partition),
	}, nil
}

func (s *Storage) Append(partitionName string, recordBatch [][]byte) (uint64, error) {
	p, err := s.partition(partitionName)
	if err != nil {
		return 0, err
	}
	return p.append(recordBatch)
}

func (s *Storage) Fetch(partitionName string, offset uint64, maxBytes int64) ([]Record, uint64, error) {
	p, err := s.partition(partitionName)
	if err != nil {
		return nil, offset, err
	}
	return p.fetch(offset, maxBytes)
}

func (s *Storage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.partitions {
		if err := p.close(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Storage) partition(name string) (*partition, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p, ok := s.partitions[name]; ok {
		return p, nil
	}
	p, err := openPartition(s.cfg.DataDir, name, s.cfg)
	if err != nil {
		return nil, err
	}
	s.partitions[name] = p
	return p, nil
}
