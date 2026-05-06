package counter

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestAnalyseCountsCodes(t *testing.T) {
	exporter := New(WithShardCount(16)).(*Exporter)

	exporter.Analyse([]byte("alpha\nbeta\nalpha\n"))
	exporter.Analyse([]byte("beta\r\ngamma\r\nalpha"))
	exporter.Analyse([]byte("\n\r\n"))

	counts := exporter.GetCurrentCounts()

	assertCount(t, counts, "alpha", 3)
	assertCount(t, counts, "beta", 2)
	assertCount(t, counts, "gamma", 1)
	if _, ok := counts[""]; ok {
		t.Fatalf("empty lines should not be counted: %#v", counts)
	}
}

func TestAnalyseConcurrent(t *testing.T) {
	exporter := New(WithShardCount(64)).(*Exporter)
	content := []byte("a\nb\nc\na\n")

	const goroutines = 128
	const iterations = 1000

	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				exporter.Analyse(content)
			}
		}()
	}
	wg.Wait()

	counts := exporter.GetCurrentCounts()

	assertCount(t, counts, "a", goroutines*iterations*2)
	assertCount(t, counts, "b", goroutines*iterations)
	assertCount(t, counts, "c", goroutines*iterations)
}

func TestSubscribeWritesReports(t *testing.T) {
	exporter := New(WithShardCount(16)).(*Exporter)
	exporter.Analyse([]byte("x\ny\nx\n"))

	fast := newRecordingWriter()
	slow := newRecordingWriter()

	if err := exporter.Subscribe(fast, time.Millisecond); err != nil {
		t.Fatalf("subscribe fast: %v", err)
	}
	if err := exporter.Subscribe(slow, 2*time.Millisecond); err != nil {
		t.Fatalf("subscribe slow: %v", err)
	}

	waitFor(t, time.Second, func() bool {
		return strings.Contains(fast.String(), "x\t2\n") &&
			strings.Contains(slow.String(), "y\t1\n")
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if !fast.Closed() || !slow.Closed() {
		t.Fatal("expected subscriber writers to be closed")
	}
}

func TestSlowSubscriberDoesNotBlockAnalyseAndShutdownClosesWriter(t *testing.T) {
	exporter := New(WithShardCount(16), WithSubscriberQueueSize(1)).(*Exporter)
	writer := newBlockingWriter()

	if err := exporter.Subscribe(writer, time.Millisecond); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	waitFor(t, time.Second, writer.WriteStarted)

	for i := 0; i < 1000; i++ {
		exporter.Analyse([]byte("hot\n"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if !writer.Closed() {
		t.Fatal("expected shutdown to close blocking writer")
	}
}

func TestSubscribeValidationAndShutdownState(t *testing.T) {
	exporter := New().(*Exporter)

	if err := exporter.Subscribe(nil, time.Second); !errors.Is(err, ErrNilWriter) {
		t.Fatalf("expected ErrNilWriter, got %v", err)
	}
	if err := exporter.Subscribe(newRecordingWriter(), 0); !errors.Is(err, ErrInvalidInterval) {
		t.Fatalf("expected ErrInvalidInterval, got %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := exporter.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}

	if err := exporter.Subscribe(newRecordingWriter(), time.Second); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}

	exporter.Analyse([]byte("ignored\n"))
	if got := exporter.GetCurrentCounts()["ignored"]; got != 0 {
		t.Fatalf("Analyse after shutdown should be ignored, got %d", got)
	}
}

func TestNewCodeCopiesCallerBuffer(t *testing.T) {
	exporter := New().(*Exporter)
	content := []byte("abc\n")

	exporter.Analyse(content)
	copy(content, "xyz\n")
	exporter.Analyse(content)

	counts := exporter.GetCurrentCounts()
	assertCount(t, counts, "abc", 1)
	assertCount(t, counts, "xyz", 1)
}

func assertCount(t *testing.T, counts map[string]uint64, code string, want uint64) {
	t.Helper()
	if got := counts[code]; got != want {
		t.Fatalf("%s count = %d, want %d; counts=%#v", strconv.Quote(code), got, want, counts)
	}
}

func waitFor(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition did not become true before timeout")
}

type recordingWriter struct {
	mu     sync.Mutex
	buf    bytes.Buffer
	closed bool
}

func newRecordingWriter() *recordingWriter {
	return &recordingWriter{}
}

func (w *recordingWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, io.ErrClosedPipe
	}
	return w.buf.Write(p)
}

func (w *recordingWriter) Close() error {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	return nil
}

func (w *recordingWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func (w *recordingWriter) Closed() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closed
}

type blockingWriter struct {
	started chan struct{}
	closed  chan struct{}
	once    sync.Once
}

func newBlockingWriter() *blockingWriter {
	return &blockingWriter{
		started: make(chan struct{}),
		closed:  make(chan struct{}),
	}
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	w.once.Do(func() {
		close(w.started)
	})
	<-w.closed
	return 0, io.ErrClosedPipe
}

func (w *blockingWriter) Close() error {
	select {
	case <-w.closed:
	default:
		close(w.closed)
	}
	return nil
}

func (w *blockingWriter) WriteStarted() bool {
	select {
	case <-w.started:
		return true
	default:
		return false
	}
}

func (w *blockingWriter) Closed() bool {
	select {
	case <-w.closed:
		return true
	default:
		return false
	}
}
