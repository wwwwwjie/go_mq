package logstore

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Config controls segment sizing and index density.
type Config struct {
	MaxSegmentBytes int64  // roll when current segment store size >= this
	MaxIndexEntries int    // roll when index entries reach this
	Compression     string // "none" or "gzip"
}

// SegmentedLog is a Kafka-like log composed of multiple segments each with a store and an index.
type SegmentedLog struct {
	mu         sync.RWMutex
	dataDir    string
	config     Config
	segments   []*segment
	nextOffset int64
}

// OpenSegmented opens or creates a segmented log under dir (e.g., topic directory).
func OpenSegmented(dir string, cfg Config) (*SegmentedLog, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	sl := &SegmentedLog{dataDir: dir, config: cfg}
	if err := sl.loadSegments(); err != nil {
		return nil, err
	}
	if len(sl.segments) == 0 {
		seg, err := newSegment(dir, 0)
		if err != nil {
			return nil, err
		}
		sl.segments = append(sl.segments, seg)
	}
	last := sl.segments[len(sl.segments)-1]
	sl.nextOffset = last.baseOffset + int64(last.numRecords)
	return sl, nil
}

func (sl *SegmentedLog) loadSegments() error {
	entries, err := os.ReadDir(sl.dataDir)
	if err != nil {
		return err
	}
	var bases []int64
	for _, e := range entries {
		name := e.Name()
		// segment store file name: <base>.log
		var base int64
		if n, _ := fmt.Sscanf(name, "%d.log", &base); n == 1 {
			bases = append(bases, base)
		}
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	for _, b := range bases {
		seg, err := newSegment(sl.dataDir, b)
		if err != nil {
			return err
		}
		if err := seg.loadCount(); err != nil {
			return err
		}
		sl.segments = append(sl.segments, seg)
	}
	return nil
}

// Append appends one record and returns its absolute offset.
func (sl *SegmentedLog) Append(data []byte) (int64, error) {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	seg := sl.activeSegment()
	// Roll if size/entries exceed
	if seg.storeSize() >= sl.config.MaxSegmentBytes || seg.indexEntries() >= sl.config.MaxIndexEntries {
		base := sl.nextOffset
		newSeg, err := newSegment(sl.dataDir, base)
		if err != nil {
			return -1, err
		}
		sl.segments = append(sl.segments, newSeg)
		seg = newSeg
	}
	rel := int32(seg.numRecords)
	pos, err := seg.appendRecord(data)
	if err != nil {
		return -1, err
	}
	if err := seg.appendIndex(rel, uint32(pos)); err != nil {
		return -1, err
	}
	off := sl.nextOffset
	sl.nextOffset++
	return off, nil
}

// ReadAt reads across segments starting at absolute offset.
func (sl *SegmentedLog) ReadAt(offset int64, maxCount int) ([][]byte, int64, error) {
	sl.mu.RLock()
	defer sl.mu.RUnlock()
	debugf("ReadAt offset=%d max=%d", offset, maxCount)
	if offset < 0 {
		return nil, offset, fmt.Errorf("invalid offset")
	}
	if maxCount <= 0 {
		return nil, offset, nil
	}
	// fast bound check: if offset is at/after log end, return EOF
	if len(sl.segments) > 0 {
		last := sl.segments[len(sl.segments)-1]
		totalEnd := last.baseOffset + int64(last.numRecords)
		if offset >= totalEnd {
			debugf("ReadAt early EOF: offset=%d >= end=%d", offset, totalEnd)
			return nil, offset, io.EOF
		}
	}
	segIdx, rel := sl.locate(offset)
	debugf("ReadAt located segIdx=%d rel=%d (segments=%d)", segIdx, rel, len(sl.segments))
	if segIdx < 0 {
		return nil, offset, io.EOF
	}
	var out [][]byte
	curOff := offset
	for segIdx < len(sl.segments) && len(out) < maxCount {
		seg := sl.segments[segIdx]
		remaining := maxCount - len(out)
		msgs, readN, err := seg.readFromRelative(rel, remaining)
		if err != nil && !errors.Is(err, io.EOF) {
			debugf("ReadAt segIdx=%d error: %v", segIdx, err)
			return out, curOff, err
		}
		if len(msgs) > 0 {
			out = append(out, msgs...)
			curOff += int64(readN)
			debugf("ReadAt segIdx=%d fetched=%d curOff=%d", segIdx, readN, curOff)
		}
		if readN < remaining {
			// current segment exhausted; move to next
			segIdx++
			rel = 0
			debugf("ReadAt advance to next segment segIdx=%d", segIdx)
			continue
		}
		// still have more messages in the same segment; advance rel within segment
		rel += int64(readN)
		debugf("ReadAt continue same segment segIdx=%d newRel=%d", segIdx, rel)
	}
	return out, curOff, nil
}

func (sl *SegmentedLog) locate(abs int64) (segIdx int, rel int64) {
	if len(sl.segments) == 0 {
		return -1, 0
	}
	// binary search by baseOffset
	lo, hi := 0, len(sl.segments)-1
	for lo <= hi {
		mid := (lo + hi) / 2
		b := sl.segments[mid].baseOffset
		nextBase := int64(1 << 62)
		if mid+1 < len(sl.segments) {
			nextBase = sl.segments[mid+1].baseOffset
		}
		if abs < b {
			hi = mid - 1
			continue
		}
		if abs >= nextBase {
			lo = mid + 1
			continue
		}
		return mid, abs - b
	}
	return -1, 0
}

func (sl *SegmentedLog) activeSegment() *segment {
	return sl.segments[len(sl.segments)-1]
}

func (sl *SegmentedLog) Close() error {
	sl.mu.Lock()
	defer sl.mu.Unlock()
	var firstErr error
	for _, s := range sl.segments {
		if err := s.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// segment represents one Kafka-like segment with a store and an index.
type segment struct {
	baseOffset int64
	storeFile  *os.File
	storeBuf   *bufio.Writer
	indexFile  *os.File
	timeIndex  *os.File
	numRecords int
}

var debugEnabled = os.Getenv("GO_MQ_DEBUG") == "1"

func debugf(format string, args ...any) {
	if debugEnabled {
		log.Printf("[seglog] "+format, args...)
	}
}

func segmentFiles(dir string, base int64) (string, string) {
	return filepath.Join(dir, fmt.Sprintf("%d.log", base)), filepath.Join(dir, fmt.Sprintf("%d.index", base))
}

func newSegment(dir string, base int64) (*segment, error) {
	logPath, idxPath := segmentFiles(dir, base)
	sf, err := os.OpenFile(logPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if _, err := sf.Seek(0, io.SeekEnd); err != nil {
		_ = sf.Close()
		return nil, err
	}
	ib, err := os.OpenFile(idxPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		_ = sf.Close()
		return nil, err
	}
	tib, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf("%d.timeindex", base)), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		_ = sf.Close()
		_ = ib.Close()
		return nil, err
	}
	seg := &segment{baseOffset: base, storeFile: sf, storeBuf: bufio.NewWriterSize(sf, 64*1024), indexFile: ib, timeIndex: tib}
	return seg, nil
}

func (s *segment) loadCount() error {
	// count index entries to set numRecords
	if _, err := s.indexFile.Seek(0, io.SeekStart); err != nil {
		return err
	}
	buf := make([]byte, 8)
	count := 0
	for {
		if _, err := io.ReadFull(s.indexFile, buf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return err
		}
		count++
	}
	s.numRecords = count
	if _, err := s.indexFile.Seek(0, io.SeekEnd); err != nil {
		return err
	}
	return nil
}

func (s *segment) storeSize() int64 {
	st, err := s.storeFile.Stat()
	if err != nil {
		return 0
	}
	return st.Size()
}

func (s *segment) indexEntries() int {
	return s.numRecords
}

const (
	recordMagic   = 0xCA
	recordVersion = 0x01
	attrGzip      = 0x01
)

// appendRecord writes one record in format:
// [u32 len][u8 magic][u8 version][u32 crc][i64 ts][u8 attrs][i32 keyLen][i32 valLen][val]
// CRC is over [ts..val]
func (s *segment) appendRecord(data []byte) (int64, error) {
	pos, err := s.storeFile.Seek(0, io.SeekEnd)
	if err != nil {
		return 0, err
	}

	// attributes and optional compression not yet used here (no key, no compression)
	keyLen := int32(-1)
	valLen := int32(len(data))
	ts := time.Now().UnixMilli()
	// build inner payload for CRC
	inner := make([]byte, 0, 8+1+4+4+len(data))
	tmp8 := make([]byte, 8)
	binary.BigEndian.PutUint64(tmp8, uint64(ts))
	inner = append(inner, tmp8...)
	inner = append(inner, byte(0)) // attrs
	tmp4 := make([]byte, 4)
	binary.BigEndian.PutUint32(tmp4, uint32(keyLen))
	inner = append(inner, tmp4...)
	binary.BigEndian.PutUint32(tmp4, uint32(valLen))
	inner = append(inner, tmp4...)
	inner = append(inner, data...)
	crc := crc32.Checksum(inner, crc32.MakeTable(crc32.Castagnoli))

	totalLen := uint32(1 + 1 + 4 + len(inner))
	lenBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(lenBuf, totalLen)
	if _, err := s.storeBuf.Write(lenBuf); err != nil {
		return 0, err
	}
	if err := s.storeBuf.WriteByte(recordMagic); err != nil {
		return 0, err
	}
	if err := s.storeBuf.WriteByte(recordVersion); err != nil {
		return 0, err
	}
	crcBuf := make([]byte, 4)
	binary.BigEndian.PutUint32(crcBuf, crc)
	if _, err := s.storeBuf.Write(crcBuf); err != nil {
		return 0, err
	}
	if _, err := s.storeBuf.Write(inner); err != nil {
		return 0, err
	}
	if err := s.storeBuf.Flush(); err != nil {
		return 0, err
	}
	if err := s.storeFile.Sync(); err != nil {
		return 0, err
	}

	// write time index: [u32 rel][i64 ts]
	if s.timeIndex != nil {
		tbuf := make([]byte, 12)
		binary.BigEndian.PutUint32(tbuf[0:4], uint32(s.numRecords))
		binary.BigEndian.PutUint64(tbuf[4:12], uint64(ts))
		if _, err := s.timeIndex.Write(tbuf); err != nil {
			return 0, err
		}
		if err := s.timeIndex.Sync(); err != nil {
			return 0, err
		}
	}

	s.numRecords++
	return pos, nil
}

func (s *segment) appendIndex(relOffset int32, position uint32) error {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint32(buf[0:4], uint32(relOffset))
	binary.BigEndian.PutUint32(buf[4:8], position)
	if _, err := s.indexFile.Write(buf); err != nil {
		return err
	}
	return s.indexFile.Sync()
}

// readFromRelative reads at most count messages starting from relative offset within this segment.
// It uses the sparse index to jump to the nearest position, then scans forward.
func (s *segment) readFromRelative(rel int64, count int) ([][]byte, int, error) {
	if rel < 0 {
		return nil, 0, fmt.Errorf("invalid rel offset")
	}
	if count <= 0 {
		return nil, 0, nil
	}
	pos, baseRel, err := s.findPosition(uint32(rel))
	if err != nil {
		return nil, 0, err
	}
	if _, err := s.storeFile.Seek(int64(pos), io.SeekStart); err != nil {
		return nil, 0, err
	}
	r := bufio.NewReader(s.storeFile)
	var out [][]byte
	// skip within this segment from nearest indexed position to requested rel
	var skipped int64
	toSkip := rel - int64(baseRel)
	debugf("readFromRelative rel=%d count=%d baseRel=%d pos=%d toSkip=%d", rel, count, baseRel, pos, toSkip)
	for skipped < toSkip {
		lenBuf := make([]byte, 4)
		if _, err := io.ReadFull(r, lenBuf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, int(skipped), io.EOF
			}
			return nil, int(skipped), err
		}
		recLen := binary.BigEndian.Uint32(lenBuf)
		if _, err := io.CopyN(io.Discard, r, int64(recLen)); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, int(skipped), io.EOF
			}
			return nil, int(skipped), err
		}
		skipped++
	}
	for i := 0; i < count; i++ {
		lenBuf := make([]byte, 4)
		if _, err := io.ReadFull(r, lenBuf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return out, len(out), err
		}
		recLen := binary.BigEndian.Uint32(lenBuf)
		rec := make([]byte, int(recLen))
		if _, err := io.ReadFull(r, rec); err != nil {
			return out, len(out), err
		}
		// detect magic/version; support old format fallback
		var payload []byte
		if len(rec) >= 1+1+4 && rec[0] == recordMagic && rec[1] == recordVersion {
			crcRead := binary.BigEndian.Uint32(rec[2:6])
			payload = rec[6:]
			crcCalc := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
			if crcCalc != crcRead {
				return out, len(out), fmt.Errorf("crc mismatch")
			}
			debugf("readFromRelative read recLen=%d magic=0x%X ver=%d payload=%dB", recLen, rec[0], rec[1], len(payload))
		} else {
			// old format: [u32 crc][payload]
			if len(rec) < 4 {
				return out, len(out), fmt.Errorf("corrupt record")
			}
			crcRead := binary.BigEndian.Uint32(rec[0:4])
			payload = rec[4:]
			crcCalc := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
			if crcCalc != crcRead {
				return out, len(out), fmt.Errorf("crc mismatch")
			}
			debugf("readFromRelative read legacy recLen=%d payload=%dB", recLen, len(payload))
		}
		// payload: [i64 ts][u8 attrs][i32 keyLen][i32 valLen][val]
		if len(payload) < 8+1+4+4 {
			return out, len(out), fmt.Errorf("corrupt payload")
		}
		// keyLen at [9:13]
		keyLen := int32(binary.BigEndian.Uint32(payload[9:13]))
		cursor := 13
		if keyLen >= 0 {
			need := int(keyLen)
			if cursor+need > len(payload) {
				return out, len(out), fmt.Errorf("corrupt key")
			}
			cursor += need
		}
		if cursor+4 > len(payload) {
			return out, len(out), fmt.Errorf("corrupt val len")
		}
		valLen := int32(binary.BigEndian.Uint32(payload[cursor : cursor+4]))
		cursor += 4
		if valLen < 0 {
			out = append(out, nil)
			continue
		}
		need := int(valLen)
		if cursor+need > len(payload) {
			return out, len(out), fmt.Errorf("corrupt value")
		}
		val := make([]byte, need)
		copy(val, payload[cursor:cursor+need])
		// optional gzip decompression based on attrs
		attrs := payload[8]
		if attrs&attrGzip == attrGzip {
			zr, err := gzip.NewReader(bytes.NewReader(val))
			if err != nil {
				return out, len(out), err
			}
			dec, err := io.ReadAll(zr)
			_ = zr.Close()
			if err != nil {
				return out, len(out), err
			}
			val = dec
		}
		out = append(out, val)
	}
	return out, len(out), nil
}

// findPosition returns the file position for the nearest index entry <= rel.
func (s *segment) findPosition(rel uint32) (uint32, uint32, error) {
	if _, err := s.indexFile.Seek(0, io.SeekStart); err != nil {
		return 0, 0, err
	}
	buf := make([]byte, 8)
	var bestPos uint32
	var bestRel uint32
	var found bool
	for {
		if _, err := io.ReadFull(s.indexFile, buf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return 0, 0, err
		}
		r := binary.BigEndian.Uint32(buf[0:4])
		p := binary.BigEndian.Uint32(buf[4:8])
		if r > rel {
			break
		}
		bestPos, bestRel, found = p, r, true
	}
	if !found {
		// No index entry yet -> start of segment
		return 0, 0, nil
	}
	return bestPos, bestRel, nil
}

func (s *segment) close() error {
	_ = s.storeBuf.Flush()
	var firstErr error
	if s.storeFile != nil {
		if err := s.storeFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.indexFile != nil {
		if err := s.indexFile.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
