package logstore

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Log is a simple append-only, length-prefixed record log.
// Records are stored as: [uint32 length][bytes...]
// Offsets are zero-based and represent the record index.
type Log struct {
	mu         sync.RWMutex
	file       *os.File
	writer     *bufio.Writer
	path       string
	nextOffset int64
}

// Open creates or opens a log file at the given directory and file name.
// If the file exists, it scans to compute nextOffset.
func Open(dir string, name string) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir: %w", err)
	}
	path := filepath.Join(dir, name)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}
	l := &Log{file: f, writer: bufio.NewWriterSize(f, 64*1024), path: path}
	no, err := l.scanOffsets()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	l.nextOffset = no
	return l, nil
}

// scanOffsets walks the file to determine the next offset.
func (l *Log) scanOffsets() (int64, error) {
	if _, err := l.file.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}
	r := bufio.NewReader(l.file)
	var count int64
	for {
		lenBuf := make([]byte, 4)
		if _, err := io.ReadFull(r, lenBuf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return 0, err
		}
		recLen := binary.BigEndian.Uint32(lenBuf)
		if recLen == 0 {
			continue
		}
		if _, err := io.CopyN(io.Discard, r, int64(recLen)); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return 0, err
		}
		count++
	}
	// Move file cursor to end for appends
	if _, err := l.file.Seek(0, io.SeekEnd); err != nil {
		return 0, err
	}
	return count, nil
}

// Append writes a record and returns its assigned offset.
func (l *Log) Append(data []byte) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	lenBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(lenBuf, uint32(len(data)))
	if _, err := l.writer.Write(lenBuf); err != nil {
		return -1, err
	}
	if _, err := l.writer.Write(data); err != nil {
		return -1, err
	}
	if err := l.writer.Flush(); err != nil {
		return -1, err
	}
	if err := l.file.Sync(); err != nil {
		return -1, err
	}
	offset := l.nextOffset
	l.nextOffset++
	return offset, nil
}

// ReadAt reads up to maxCount records starting from offset. Returns records and next offset.
func (l *Log) ReadAt(offset int64, maxCount int) ([][]byte, int64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if offset < 0 {
		return nil, offset, fmt.Errorf("invalid offset")
	}
	if _, err := l.file.Seek(0, io.SeekStart); err != nil {
		return nil, offset, err
	}
	r := bufio.NewReader(l.file)
	var current int64
	for current < offset {
		lenBuf := make([]byte, 4)
		if _, err := io.ReadFull(r, lenBuf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, current, io.EOF
			}
			return nil, current, err
		}
		recLen := binary.BigEndian.Uint32(lenBuf)
		if _, err := io.CopyN(io.Discard, r, int64(recLen)); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, current, io.EOF
			}
			return nil, current, err
		}
		current++
	}
	var out [][]byte
	for i := 0; i < maxCount; i++ {
		lenBuf := make([]byte, 4)
		if _, err := io.ReadFull(r, lenBuf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return out, offset + int64(i), err
		}
		recLen := binary.BigEndian.Uint32(lenBuf)
		rec := make([]byte, int(recLen))
		if _, err := io.ReadFull(r, rec); err != nil {
			return out, offset + int64(i), err
		}
		out = append(out, rec)
	}
	return out, offset + int64(len(out)), nil
}

// Close closes the underlying file.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.writer != nil {
		_ = l.writer.Flush()
	}
	if l.file != nil {
		return l.file.Close()
	}
	return nil
}
