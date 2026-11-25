package n8p

import (
	"io"
	"slices"
)

var responseBufferSizes = [...]int{1 << 10, 4 << 10, 16 << 10, 64 << 10}

const idleBuffersPerSize = 16

// Small, bounded free lists. Larger allocations are never retained, and free
// buffers are zeroed before another request can borrow them. A nil pool just
// allocates fresh buffers, which lets the allocation benchmark isolate reuse.
type responseBuffers struct {
	idle [len(responseBufferSizes)]chan []byte
}

func newResponseBuffers() *responseBuffers {
	p := &responseBuffers{}
	for i := range p.idle {
		p.idle[i] = make(chan []byte, idleBuffersPerSize)
	}
	return p
}

func (p *responseBuffers) take(size int) []byte {
	if p != nil {
		if i := slices.Index(responseBufferSizes[:], size); i >= 0 {
			select {
			case buf := <-p.idle[i]:
				return buf
			default:
			}
		}
	}
	return make([]byte, size)
}

func (p *responseBuffers) put(buf []byte) {
	if p == nil {
		return
	}
	i := slices.Index(responseBufferSizes[:], cap(buf))
	if i < 0 || len(p.idle[i]) == cap(p.idle[i]) {
		return
	}
	buf = buf[:cap(buf)]
	clear(buf)
	select {
	case p.idle[i] <- buf:
	default:
	}
}

func nextResponseCapacity(current, limit int) int {
	for _, size := range responseBufferSizes {
		if current < size {
			return min(size, limit)
		}
	}
	return min(current*2, limit)
}

func readUnknownHTTPBody(r io.Reader, limit int, buffers *responseBuffers) (_ []byte, err error) {
	buf := buffers.take(nextResponseCapacity(0, limit))
	defer func() {
		if err != nil {
			buffers.put(buf)
		}
	}()
	var probe [1]byte
	var used, emptyReads int
	for {
		dst := buf[used:]
		full := len(dst) == 0
		if full {
			// Check for end of body before growing a full buffer, including
			// at the hard limit. Only the single probe byte can exceed it.
			dst = probe[:]
		}
		n, readErr := r.Read(dst)
		if readErr != nil && readErr != io.EOF {
			return nil, readErr
		}
		if n == 0 && readErr == nil {
			emptyReads++
			if emptyReads == 100 {
				return nil, io.ErrNoProgress
			}
			continue
		}
		emptyReads = 0
		if full && n != 0 {
			if used == limit {
				return nil, errHTTPResponseTooLarge
			}
			next := buffers.take(nextResponseCapacity(used, limit))
			copy(next, buf)
			buffers.put(buf)
			buf = next
			buf[used] = probe[0]
		}
		used += n
		if readErr == io.EOF {
			return buf[:used], nil
		}
	}
}
