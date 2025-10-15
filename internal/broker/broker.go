package broker

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/username/go_mq/internal/logstore"
)

// Broker manages topics backed by append-only logs.
type Broker struct {
	mu      sync.RWMutex
	dataDir string
	topics  map[string]*Topic
}

type Topic struct {
	name string
	// Switch to segmented log
	slog *logstore.SegmentedLog
}

func New(dataDir string) *Broker {
	return &Broker{
		dataDir: dataDir,
		topics:  make(map[string]*Topic),
	}
}

// Load scans dataDir for existing topic directories and opens their logs.
func (b *Broker) Load() error {
	entries, err := os.ReadDir(b.dataDir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		name := e.Name()
		topicPath := filepath.Join(b.dataDir, name)
		cfg := logstore.Config{MaxSegmentBytes: 1 << 20, MaxIndexEntries: 1000}
		lg, err := logstore.OpenSegmented(topicPath, cfg)
		if err != nil {
			return fmt.Errorf("load topic %s: %w", name, err)
		}
		b.mu.Lock()
		b.topics[name] = &Topic{name: name, slog: lg}
		b.mu.Unlock()
	}
	return nil
}

// CreateTopic creates a topic backed by a single-partition log file.
func (b *Broker) CreateTopic(name string) error {
	if name == "" {
		return errors.New("topic name required")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.topics[name]; ok {
		return nil
	}
	logPath := filepath.Join(b.dataDir, name)
	cfg := logstore.Config{MaxSegmentBytes: 1 << 20, MaxIndexEntries: 1000}
	lg, err := logstore.OpenSegmented(logPath, cfg)
	if err != nil {
		return fmt.Errorf("open segmented log: %w", err)
	}
	b.topics[name] = &Topic{name: name, slog: lg}
	return nil
}

// Produce appends a message to the topic and returns the offset.
func (b *Broker) Produce(topic string, msg []byte) (int64, error) {
	b.mu.RLock()
	t, ok := b.topics[topic]
	b.mu.RUnlock()
	if !ok {
		return -1, fmt.Errorf("topic not found: %s", topic)
	}
	return t.slog.Append(msg)
}

// Consume reads up to maxCount messages starting at offset.
func (b *Broker) Consume(topic string, offset int64, maxCount int) ([][]byte, int64, error) {
	b.mu.RLock()
	t, ok := b.topics[topic]
	b.mu.RUnlock()
	if !ok {
		return nil, offset, fmt.Errorf("topic not found: %s", topic)
	}
	return t.slog.ReadAt(offset, maxCount)
}

// Topics returns a copy of current topic names.
func (b *Broker) Topics() []string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]string, 0, len(b.topics))
	for k := range b.topics {
		out = append(out, k)
	}
	return out
}
