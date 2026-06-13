package ring

import (
	"errors"
	"sync/atomic"
)

var (
	ErrBufferFull  = errors.New("ring buffer full")
	ErrBufferEmpty = errors.New("ring buffer empty")
)

type Buffer struct {
	buf    []byte
	size   int
	mask   int
	head   int64
	tail   int64
	count  int64
	closed int32
	wait   chan struct{}
}

func NewBuffer(size int) *Buffer {
	realSize := 1
	for realSize < size {
		realSize <<= 1
	}
	return &Buffer{
		buf:  make([]byte, realSize),
		size: realSize,
		mask: realSize - 1,
		wait: make(chan struct{}, 1),
	}
}

func (rb *Buffer) Write(data []byte) (int, error) {
	if atomic.LoadInt32(&rb.closed) == 1 {
		return 0, errors.New("ring buffer closed")
	}
	n := len(data)
	available := int64(rb.size) - atomic.LoadInt64(&rb.count)
	if int64(n) > available {
		n = int(available)
	}
	if n == 0 {
		return 0, ErrBufferFull
	}
	tail := atomic.LoadInt64(&rb.tail)
	for i := 0; i < n; i++ {
		rb.buf[int(tail)&rb.mask] = data[i]
		tail++
	}
	atomic.StoreInt64(&rb.tail, tail)
	atomic.AddInt64(&rb.count, int64(n))

	select {
	case rb.wait <- struct{}{}:
	default:
	}
	return n, nil
}

func (rb *Buffer) Read(out []byte) (int, error) {
	for {
		count := atomic.LoadInt64(&rb.count)
		if count == 0 {
			if atomic.LoadInt32(&rb.closed) == 1 {
				return 0, ErrBufferEmpty
			}
			<-rb.wait
			continue
		}
		n := len(out)
		if int64(n) > count {
			n = int(count)
		}
		head := atomic.LoadInt64(&rb.head)
		for i := 0; i < n; i++ {
			out[i] = rb.buf[int(head)&rb.mask]
			head++
		}
		atomic.StoreInt64(&rb.head, head)
		atomic.AddInt64(&rb.count, -int64(n))
		return n, nil
	}
}

func (rb *Buffer) ReadNonBlocking(out []byte) (int, error) {
	count := atomic.LoadInt64(&rb.count)
	if count == 0 {
		return 0, ErrBufferEmpty
	}
	n := len(out)
	if int64(n) > count {
		n = int(count)
	}
	head := atomic.LoadInt64(&rb.head)
	for i := 0; i < n; i++ {
		out[i] = rb.buf[int(head)&rb.mask]
		head++
	}
	atomic.StoreInt64(&rb.head, head)
	atomic.AddInt64(&rb.count, -int64(n))
	return n, nil
}

func (rb *Buffer) Available() int {
	return int(atomic.LoadInt64(&rb.count))
}

func (rb *Buffer) Cap() int {
	return rb.size
}

func (rb *Buffer) Close() {
	atomic.StoreInt32(&rb.closed, 1)
	select {
	case rb.wait <- struct{}{}:
	default:
	}
}
