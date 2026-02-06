package main

import (
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const (
	recordHeaderBaseSize = 8 + 4
	recordChecksumSize   = 4
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "log-dump":
		logDump(os.Args[2:])
	case "segment-verify":
		segmentVerify(os.Args[2:])
	case "offset-inspect":
		offsetInspect(os.Args[2:])
	default:
		usage()
		os.Exit(1)
	}
}

func usage() {
	fmt.Println("Usage:")
	fmt.Println("  storage-tool log-dump --segment <path> [--checksums]")
	fmt.Println("  storage-tool segment-verify --segment <path> [--checksums]")
	fmt.Println("  storage-tool offset-inspect --partition-dir <path>")
}

func logDump(args []string) {
	flags := flag.NewFlagSet("log-dump", flag.ExitOnError)
	segmentPath := flags.String("segment", "", "segment file path")
	checksums := flags.Bool("checksums", false, "validate record checksums")
	_ = flags.Parse(args)

	if *segmentPath == "" {
		exitWithError(fmt.Errorf("--segment is required"))
	}

	file, err := os.Open(*segmentPath)
	if err != nil {
		exitWithError(err)
	}
	defer file.Close()

	index := 0
	for {
		offset, payload, _, err := readRecord(file, *checksums)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			exitWithError(err)
		}
		fmt.Printf("[%d] offset=%d size=%d payload=%q\n", index, offset, len(payload), payload)
		index++
	}
}

func segmentVerify(args []string) {
	flags := flag.NewFlagSet("segment-verify", flag.ExitOnError)
	segmentPath := flags.String("segment", "", "segment file path")
	checksums := flags.Bool("checksums", false, "validate record checksums")
	_ = flags.Parse(args)

	if *segmentPath == "" {
		exitWithError(fmt.Errorf("--segment is required"))
	}

	file, err := os.Open(*segmentPath)
	if err != nil {
		exitWithError(err)
	}
	defer file.Close()

	for {
		_, _, _, err := readRecord(file, *checksums)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				fmt.Println("segment ok")
				return
			}
			exitWithError(err)
		}
	}
}

func offsetInspect(args []string) {
	flags := flag.NewFlagSet("offset-inspect", flag.ExitOnError)
	partitionDir := flags.String("partition-dir", "", "partition directory path")
	_ = flags.Parse(args)

	if *partitionDir == "" {
		exitWithError(fmt.Errorf("--partition-dir is required"))
	}
	entries, err := os.ReadDir(*partitionDir)
	if err != nil {
		exitWithError(err)
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".log" {
			continue
		}
		fmt.Println(entry.Name())
	}
}

func readRecord(r io.Reader, checksums bool) (uint64, []byte, int64, error) {
	var header [recordHeaderBaseSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, nil, 0, err
	}
	offset := binary.BigEndian.Uint64(header[:8])
	size := binary.BigEndian.Uint32(header[8:])
	payload := make([]byte, size)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, 0, err
	}
	if checksums {
		var checksumBuf [recordChecksumSize]byte
		if _, err := io.ReadFull(r, checksumBuf[:]); err != nil {
			return 0, nil, 0, err
		}
		expected := binary.BigEndian.Uint32(checksumBuf[:])
		actual := crc32.ChecksumIEEE(payload)
		if expected != actual {
			return 0, nil, 0, fmt.Errorf("checksum mismatch at offset %d", offset)
		}
	}
	bytes := int64(recordHeaderBaseSize + len(payload))
	if checksums {
		bytes += recordChecksumSize
	}
	return offset, payload, bytes, nil
}

func exitWithError(err error) {
	fmt.Fprintf(os.Stderr, "error: %v\n", err)
	os.Exit(1)
}
