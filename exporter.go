package counter

import (
	"context"
	"errors"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

type DataExporter interface {
	Analyse(content []byte)
	GetCurrentCounts() map[string]uint64
	Subscribe(writer io.WriteCloser, interval time.Duration) error
	Shutdown(ctx context.Context) error
}

var (
	ErrClosed          = errors.New("counter: exporter is shut down")
	ErrNilWriter       = errors.New("counter: nil subscriber writer")
	ErrInvalidInterval = errors.New("counter: subscriber interval must be positive")
)

const (
	defaultShardCount          = 256
	defaultSubscriberQueueSize = 1
	defaultReportBufferSize    = 32 * 1024
	maxPooledReportBufferSize  = 1 << 20

	cacheLineSize = 64

	fnv64Offset = 14695981039346656037
	fnv64Prime  = 1099511628211
)

type config struct {
	shardCount          int
	initialShardCap     int
	subscriberQueueSize int
}

type Option func(*config)

func WithShardCount(n int) Option {
	return func(cfg *config) {
		if n > 0 {
			cfg.shardCount = n
		}
	}
}

func WithInitialShardCapacity(n int) Option {
	return func(cfg *config) {
		if n > 0 {
			cfg.initialShardCap = n
		}
	}
}

func WithSubscriberQueueSize(n int) Option {
	return func(cfg *config) {
		if n > 0 {
			cfg.subscriberQueueSize = n
		}
	}
}

func New(options ...Option) DataExporter {
	cfg := config{
		shardCount:          defaultShardCount,
		subscriberQueueSize: defaultSubscriberQueueSize,
	}
	for _, option := range options {
		if option != nil {
			option(&cfg)
		}
	}

	shardCount := nextPowerOfTwo(cfg.shardCount)
	e := &Exporter{
		shards:              make([]shard, shardCount),
		shardMask:           uint64(shardCount - 1),
		subscribers:         make(map[*subscriber]struct{}),
		subscriberQueueSize: cfg.subscriberQueueSize,
		shutdownDone:        make(chan struct{}),
	}
	for i := range e.shards {
		e.shards[i].counts = make(map[string]*counter, cfg.initialShardCap)
	}
	e.reportBuffers.New = func() any {
		buf := make([]byte, 0, defaultReportBufferSize)
		return &buf
	}

	return e
}

type Exporter struct {
	shards    []shard
	shardMask uint64

	closed atomic.Bool

	subscribersMu       sync.Mutex
	subscribers         map[*subscriber]struct{}
	subscriberQueueSize int

	reportBuffers sync.Pool

	wg           sync.WaitGroup
	shutdownOnce sync.Once
	shutdownDone chan struct{}
}

type shard struct {
	mu     sync.RWMutex
	counts map[string]*counter
}

type counter struct {
	_     [cacheLineSize]byte
	value atomic.Uint64
	_     [cacheLineSize]byte
}

func (e *Exporter) Analyse(content []byte) {
	if e == nil || len(content) == 0 || e.closed.Load() {
		return
	}

	start := 0
	hash := uint64(fnv64Offset)
	pendingCR := false

	for i, b := range content {
		switch b {
		case '\r':
			if pendingCR {
				hash = addHashByte(hash, '\r')
			}
			pendingCR = true
		case '\n':
			end := i
			if pendingCR {
				end = i - 1
			}
			e.addCode(content[start:end], hash)
			start = i + 1
			hash = fnv64Offset
			pendingCR = false
		default:
			if pendingCR {
				hash = addHashByte(hash, '\r')
				pendingCR = false
			}
			hash = addHashByte(hash, b)
		}
	}

	if start < len(content) {
		end := len(content)
		if pendingCR {
			end--
		}
		e.addCode(content[start:end], hash)
	}
}

func (e *Exporter) GetCurrentCounts() map[string]uint64 {
	if e == nil {
		return nil
	}

	total := 0
	for i := range e.shards {
		s := &e.shards[i]
		s.mu.RLock()
		total += len(s.counts)
		s.mu.RUnlock()
	}

	snapshot := make(map[string]uint64, total)
	for i := range e.shards {
		s := &e.shards[i]
		s.mu.RLock()
		for code, c := range s.counts {
			snapshot[code] = c.value.Load()
		}
		s.mu.RUnlock()
	}

	return snapshot
}

func (e *Exporter) addCode(code []byte, hash uint64) {
	if len(code) == 0 {
		return
	}

	s := &e.shards[hash&e.shardMask]
	lookupKey := bytesToString(code)

	s.mu.RLock()
	c := s.counts[lookupKey]
	s.mu.RUnlock()
	if c != nil {
		c.value.Add(1)
		return
	}

	s.mu.Lock()
	c = s.counts[lookupKey]
	if c == nil {
		stableKey := string(code)
		c = &counter{}
		c.value.Store(1)
		s.counts[stableKey] = c
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	c.value.Add(1)
}

func addHashByte(hash uint64, b byte) uint64 {
	hash ^= uint64(b)
	hash *= fnv64Prime
	return hash
}

func bytesToString(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}

func nextPowerOfTwo(n int) int {
	if n <= 1 {
		return 1
	}
	n--
	for shift := 1; shift < strconv.IntSize; shift <<= 1 {
		n |= n >> shift
	}
	return n + 1
}
