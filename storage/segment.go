package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"time"
)

const (
	recordHeaderBaseSize = 8 + 4
	recordChecksumSize   = 4
)

type indexEntry struct {
	Offset uint64
	Pos    int64
}

type segment struct {
	baseOffset uint64
	nextOffset uint64
	path       string
	file       *os.File
	index      []indexEntry
	createdAt  time.Time
	sizeBytes  int64
}

func openSegment(path string, baseOffset uint64) (*segment, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	seg := &segment{
		baseOffset: baseOffset,
		nextOffset: baseOffset,
		path:       path,
		file:       file,
		createdAt:  info.ModTime(),
		sizeBytes:  info.Size(),
	}
	return seg, nil
}

func rebuildSegment(seg *segment, cfg Config) error {
	reader := bufio.NewReader(seg.file)
	var (
		pos             int64
		index           []indexEntry
		msgsSinceIndex  uint64
		bytesSinceIndex int64
		lastGoodPos     int64
	)

	for {
		offset, payload, recordBytes, err := readRecord(reader, cfg)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return err
		}

		if msgsSinceIndex == 0 || msgsSinceIndex >= cfg.IndexIntervalMessages || bytesSinceIndex >= cfg.IndexIntervalBytes {
			index = append(index, indexEntry{Offset: offset, Pos: pos})
			msgsSinceIndex = 0
			bytesSinceIndex = 0
		}

		msgsSinceIndex++
		bytesSinceIndex += recordBytes
		pos += recordBytes
		lastGoodPos = pos
		seg.nextOffset = offset + 1
		_ = payload
	}

	if lastGoodPos < seg.sizeBytes {
		if err := seg.file.Truncate(lastGoodPos); err != nil {
			return err
		}
		if _, err := seg.file.Seek(0, io.SeekEnd); err != nil {
			return err
		}
		seg.sizeBytes = lastGoodPos
	}

	seg.index = index
	seg.sizeBytes = lastGoodPos
	return nil
}

func (s *segment) appendRecords(baseOffset uint64, records [][]byte, cfg Config) (uint64, error) {
	if len(records) == 0 {
		return baseOffset, nil
	}
	if baseOffset < s.nextOffset {
		return 0, fmt.Errorf("base offset %d lower than next offset %d", baseOffset, s.nextOffset)
	}

	writer := bufio.NewWriter(s.file)
	pos, err := s.file.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, err
	}
	msgsSinceIndex := uint64(0)
	bytesSinceIndex := int64(0)
	if len(s.index) > 0 {
		msgsSinceIndex = (s.nextOffset - s.index[len(s.index)-1].Offset)
		bytesSinceIndex = s.sizeBytes - s.index[len(s.index)-1].Pos
	}
	nextOffset := baseOffset
	for _, record := range records {
		if msgsSinceIndex == 0 || msgsSinceIndex >= cfg.IndexIntervalMessages || bytesSinceIndex >= cfg.IndexIntervalBytes {
			s.index = append(s.index, indexEntry{Offset: nextOffset, Pos: pos})
			msgsSinceIndex = 0
			bytesSinceIndex = 0
		}
		if err := writeRecord(writer, nextOffset, record, cfg); err != nil {
			return 0, err
		}
		recordBytes := recordSizeBytes(len(record), cfg)
		pos += recordBytes
		s.sizeBytes += recordBytes
		msgsSinceIndex++
		bytesSinceIndex += recordBytes
		nextOffset++
	}
	if err := writer.Flush(); err != nil {
		return 0, err
	}
	s.nextOffset = nextOffset
	return baseOffset, nil
}

func (s *segment) close() error {
	if s.file != nil {
		return s.file.Close()
	}
	return nil
}

func segmentPath(dir string, baseOffset uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%012d.log", baseOffset))
}

func readRecordHeader(r io.Reader) (uint64, uint32, error) {
	var buf [recordHeaderBaseSize]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return 0, 0, err
	}
	offset := binary.BigEndian.Uint64(buf[:8])
	size := binary.BigEndian.Uint32(buf[8:])
	return offset, size, nil
}

func readRecord(r io.Reader, cfg Config) (uint64, []byte, int64, error) {
	offset, size, err := readRecordHeader(r)
	if err != nil {
		return 0, nil, 0, err
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, 0, err
	}
	if cfg.EnableRecordChecksums {
		var checksumBuf [recordChecksumSize]byte
		if _, err := io.ReadFull(r, checksumBuf[:]); err != nil {
			return 0, nil, 0, err
		}
		expected := binary.BigEndian.Uint32(checksumBuf[:])
		actual := checksumPayload(payload)
		if actual != expected {
			return 0, nil, 0, ErrCorruptRecord
		}
	}
	return offset, payload, recordSizeBytes(len(payload), cfg), nil
}

func writeRecord(w io.Writer, offset uint64, payload []byte, cfg Config) error {
	var buf [recordHeaderBaseSize]byte
	binary.BigEndian.PutUint64(buf[:8], offset)
	binary.BigEndian.PutUint32(buf[8:], uint32(len(payload)))
	if _, err := w.Write(buf[:]); err != nil {
		return err
	}
	if _, err := w.Write(payload); err != nil {
		return err
	}
	if cfg.EnableRecordChecksums {
		var checksumBuf [recordChecksumSize]byte
		binary.BigEndian.PutUint32(checksumBuf[:], checksumPayload(payload))
		if _, err := w.Write(checksumBuf[:]); err != nil {
			return err
		}
	}
	return nil
}

func recordSizeBytes(payloadLen int, cfg Config) int64 {
	bytes := int64(recordHeaderBaseSize + payloadLen)
	if cfg.EnableRecordChecksums {
		bytes += recordChecksumSize
	}
	return bytes
}

func checksumPayload(payload []byte) uint32 {
	return crc32.ChecksumIEEE(payload)
}
