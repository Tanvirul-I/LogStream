package storage

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

type partition struct {
	name       string
	dir        string
	segments   []*segment
	cfg        Config
	mu         sync.Mutex
	lastFsync  time.Time
	nextOffset uint64
}

func openPartition(dir, name string, cfg Config) (*partition, error) {
	pdir := filepath.Join(dir, name)
	if err := os.MkdirAll(pdir, 0o755); err != nil {
		return nil, err
	}
	p := &partition{
		name: name,
		dir:  pdir,
		cfg:  cfg,
	}
	if err := p.loadSegments(); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *partition) loadSegments() error {
	entries, err := os.ReadDir(p.dir)
	if err != nil {
		return err
	}
	var segments []*segment
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".log" {
			continue
		}
		baseOffset, err := parseBaseOffset(entry.Name())
		if err != nil {
			continue
		}
		path := filepath.Join(p.dir, entry.Name())
		seg, err := openSegment(path, baseOffset)
		if err != nil {
			return err
		}
		if err := rebuildSegment(seg, p.cfg); err != nil {
			_ = seg.close()
			return err
		}
		segments = append(segments, seg)
	}
	sort.Slice(segments, func(i, j int) bool {
		return segments[i].baseOffset < segments[j].baseOffset
	})
	p.segments = segments
	if len(segments) > 0 {
		last := segments[len(segments)-1]
		p.nextOffset = last.nextOffset
	} else {
		p.nextOffset = 0
	}
	if len(segments) == 0 {
		_, err := p.rollSegmentLocked()
		return err
	}
	return nil
}

func (p *partition) append(records [][]byte) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if len(records) == 0 {
		return p.nextOffset, nil
	}

	seg := p.activeSegment()
	if seg == nil {
		var err error
		seg, err = p.rollSegmentLocked()
		if err != nil {
			return 0, err
		}
	}

	if p.shouldRoll(seg) {
		var err error
		seg, err = p.rollSegmentLocked()
		if err != nil {
			return 0, err
		}
	}

	baseOffset := p.nextOffset
	if _, err := seg.appendRecords(baseOffset, records, p.cfg); err != nil {
		return 0, err
	}
	p.nextOffset += uint64(len(records))
	if err := p.maybeFsync(seg); err != nil {
		return 0, err
	}
	if err := p.enforceRetentionLocked(); err != nil {
		return 0, err
	}
	return baseOffset, nil
}

func (p *partition) fetch(offset uint64, maxBytes int64) ([]Record, uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	seg := p.findSegment(offset)
	if seg == nil {
		return nil, offset, nil
	}
	records, nextOffset, err := p.readFromSegment(seg, offset, maxBytes)
	if err != nil {
		return nil, offset, err
	}
	return records, nextOffset, nil
}

func (p *partition) readFromSegment(seg *segment, offset uint64, maxBytes int64) ([]Record, uint64, error) {
	readerFile, err := os.Open(seg.path)
	if err != nil {
		return nil, offset, err
	}
	defer readerFile.Close()

	startPos := p.seekPosition(seg, offset)
	if _, err := readerFile.Seek(startPos, io.SeekStart); err != nil {
		return nil, offset, err
	}

	reader := bufio.NewReader(readerFile)
	var (
		records    []Record
		bytesRead  int64
		nextOffset = offset
		shouldStop = false
	)
	for !shouldStop {
		recordOffset, payload, recordBytes, err := readRecord(reader, p.cfg)
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				break
			}
			return records, nextOffset, err
		}
		if recordOffset < offset {
			continue
		}
		if bytesRead+recordBytes > maxBytes && len(records) > 0 {
			shouldStop = true
			break
		}
		records = append(records, Record{Offset: recordOffset, Data: payload})
		bytesRead += recordBytes
		nextOffset = recordOffset + 1
		if bytesRead >= maxBytes {
			break
		}
	}
	if len(records) == 0 {
		return records, offset, nil
	}
	if segIndex := p.findSegment(nextOffset); segIndex != nil && segIndex != seg {
		// keep nextOffset as is
	}
	return records, nextOffset, nil
}

func (p *partition) seekPosition(seg *segment, offset uint64) int64 {
	if len(seg.index) == 0 {
		return 0
	}
	idx := sort.Search(len(seg.index), func(i int) bool {
		return seg.index[i].Offset > offset
	})
	if idx == 0 {
		return 0
	}
	entry := seg.index[idx-1]
	return entry.Pos
}

func (p *partition) activeSegment() *segment {
	if len(p.segments) == 0 {
		return nil
	}
	return p.segments[len(p.segments)-1]
}

func (p *partition) shouldRoll(seg *segment) bool {
	if seg == nil {
		return true
	}
	if p.cfg.MaxSegmentBytes > 0 && seg.sizeBytes >= p.cfg.MaxSegmentBytes {
		return true
	}
	if p.cfg.MaxSegmentAge > 0 && time.Since(seg.createdAt) >= p.cfg.MaxSegmentAge {
		return true
	}
	return false
}

func (p *partition) rollSegmentLocked() (*segment, error) {
	baseOffset := p.nextOffset
	path := segmentPath(p.dir, baseOffset)
	seg, err := openSegment(path, baseOffset)
	if err != nil {
		return nil, err
	}
	seg.createdAt = time.Now()
	p.segments = append(p.segments, seg)
	return seg, nil
}

func (p *partition) findSegment(offset uint64) *segment {
	if len(p.segments) == 0 {
		return nil
	}
	idx := sort.Search(len(p.segments), func(i int) bool {
		return p.segments[i].baseOffset > offset
	})
	if idx == 0 {
		return p.segments[0]
	}
	segment := p.segments[idx-1]
	if offset < segment.baseOffset {
		return nil
	}
	return segment
}

func (p *partition) enforceRetentionLocked() error {
	if p.cfg.RetentionMaxAge == 0 && p.cfg.RetentionMaxBytes == 0 {
		return nil
	}
	now := time.Now()
	var totalBytes int64
	for _, seg := range p.segments {
		totalBytes += seg.sizeBytes
	}
	var remaining []*segment
	for _, seg := range p.segments {
		ageExceeded := p.cfg.RetentionMaxAge > 0 && now.Sub(seg.createdAt) > p.cfg.RetentionMaxAge
		bytesExceeded := p.cfg.RetentionMaxBytes > 0 && totalBytes > p.cfg.RetentionMaxBytes
		if ageExceeded || bytesExceeded {
			totalBytes -= seg.sizeBytes
			if err := seg.close(); err != nil {
				return err
			}
			if err := os.Remove(seg.path); err != nil && !os.IsNotExist(err) {
				return err
			}
			continue
		}
		remaining = append(remaining, seg)
	}
	p.segments = remaining
	return nil
}

func (p *partition) maybeFsync(seg *segment) error {
	switch p.cfg.FsyncPolicy {
	case FsyncAlways:
		return seg.file.Sync()
	case FsyncInterval:
		if time.Since(p.lastFsync) >= p.cfg.FsyncInterval {
			p.lastFsync = time.Now()
			return seg.file.Sync()
		}
	}
	return nil
}

func (p *partition) close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, seg := range p.segments {
		if err := seg.close(); err != nil {
			return err
		}
	}
	return nil
}

func parseBaseOffset(name string) (uint64, error) {
	var offset uint64
	_, err := fmt.Sscanf(name, "%d.log", &offset)
	return offset, err
}
