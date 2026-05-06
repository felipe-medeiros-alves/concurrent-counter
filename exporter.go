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

// Option configures an Exporter returned by New.
type Option func(*config)

// WithShardCount configures the number of shards used by the counter map.
// Non-power-of-two values are rounded up to the next power of two.
func WithShardCount(n int) Option {
	return func(cfg *config) {
		if n > 0 {
			cfg.shardCount = n
		}
	}
}

// WithInitialShardCapacity preallocates each shard map.
func WithInitialShardCapacity(n int) Option {
	return func(cfg *config) {
		if n > 0 {
			cfg.initialShardCap = n
		}
	}
}

// WithSubscriberQueueSize configures each subscriber's bounded pending-report
// queue. A size of one coalesces slow subscriber ticks with minimal memory.
func WithSubscriberQueueSize(n int) Option {
	return func(cfg *config) {
		if n > 0 {
			cfg.subscriberQueueSize = n
		}
	}
}

// New creates a production-oriented DataExporter.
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

// Exporter is the concrete implementation behind DataExporter.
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

// counter is padded to reduce false sharing when a small number of hot codes
// are incremented concurrently by many goroutines.
type counter struct {
	_     [cacheLineSize]byte
	value atomic.Uint64
	_     [cacheLineSize]byte
}

type subscriber struct {
	writer   io.WriteCloser
	interval time.Duration
	requests chan struct{}
	stop     chan struct{}
	once     sync.Once
}

// Analyse parses content as newline-separated codes and counts each non-empty
// code. It is safe for concurrent use by many goroutines.
//
// The caller must not mutate content while Analyse is running. Existing codes
// are looked up without copying; new codes are copied into stable string keys
// because content ownership stays with the caller.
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

// GetCurrentCounts returns a point-in-time copy of all current counts.
// The returned map is owned by the caller.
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

// Subscribe registers writer for periodic reports. Each subscriber has its own
// ticker and bounded single-item report queue by default. Slow subscribers do
// not block Analyse and do not accumulate unbounded snapshots.
func (e *Exporter) Subscribe(writer io.WriteCloser, interval time.Duration) error {
	if e == nil || e.closed.Load() {
		return ErrClosed
	}
	if writer == nil {
		return ErrNilWriter
	}
	if interval <= 0 {
		return ErrInvalidInterval
	}

	s := &subscriber{
		writer:   writer,
		interval: interval,
		requests: make(chan struct{}, e.subscriberQueueSize),
		stop:     make(chan struct{}),
	}

	e.subscribersMu.Lock()
	if e.closed.Load() {
		e.subscribersMu.Unlock()
		return ErrClosed
	}
	e.subscribers[s] = struct{}{}
	e.wg.Add(2)
	e.subscribersMu.Unlock()

	go e.runSubscriberTicker(s)
	go e.runSubscriberWriter(s)

	return nil
}

// Shutdown stops subscribers, closes their writers to unblock in-flight writes,
// and waits until all subscriber goroutines exit or ctx is cancelled.
func (e *Exporter) Shutdown(ctx context.Context) error {
	if e == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	e.shutdownOnce.Do(func() {
		e.closed.Store(true)

		e.subscribersMu.Lock()
		subscribers := make([]*subscriber, 0, len(e.subscribers))
		for s := range e.subscribers {
			subscribers = append(subscribers, s)
		}
		e.subscribersMu.Unlock()

		for _, s := range subscribers {
			s.close()
		}

		go func() {
			e.wg.Wait()
			close(e.shutdownDone)
		}()
	})

	select {
	case <-e.shutdownDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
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

func (e *Exporter) runSubscriberTicker(s *subscriber) {
	defer e.wg.Done()

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			select {
			case s.requests <- struct{}{}:
			default:
			}
		}
	}
}

func (e *Exporter) runSubscriberWriter(s *subscriber) {
	defer e.wg.Done()
	defer e.removeSubscriber(s)

	for {
		select {
		case <-s.stop:
			return
		case <-s.requests:
			if err := e.writeSnapshot(s.writer); err != nil {
				s.close()
				return
			}
		}
	}
}

func (e *Exporter) writeSnapshot(writer io.Writer) error {
	bufPtr := e.reportBuffers.Get().(*[]byte)
	buf := (*bufPtr)[:0]
	buf = e.appendSnapshot(buf)

	n, err := writer.Write(buf)
	if err == nil && n != len(buf) {
		err = io.ErrShortWrite
	}

	if cap(buf) <= maxPooledReportBufferSize {
		*bufPtr = buf[:0]
		e.reportBuffers.Put(bufPtr)
	}

	return err
}

func (e *Exporter) appendSnapshot(dst []byte) []byte {
	for i := range e.shards {
		s := &e.shards[i]
		s.mu.RLock()
		for code, c := range s.counts {
			dst = append(dst, code...)
			dst = append(dst, '\t')
			dst = strconv.AppendUint(dst, c.value.Load(), 10)
			dst = append(dst, '\n')
		}
		s.mu.RUnlock()
	}
	return dst
}

func (e *Exporter) removeSubscriber(s *subscriber) {
	e.subscribersMu.Lock()
	delete(e.subscribers, s)
	e.subscribersMu.Unlock()
}

func (s *subscriber) close() {
	s.once.Do(func() {
		close(s.stop)
		_ = s.writer.Close()
	})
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
