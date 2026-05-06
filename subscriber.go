package counter

import (
	"context"
	"io"
	"strconv"
	"sync"
	"time"
)

type subscriber struct {
	writer   io.WriteCloser
	interval time.Duration
	requests chan struct{}
	stop     chan struct{}
	once     sync.Once
}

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
