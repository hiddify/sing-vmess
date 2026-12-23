package vmess

import (
	"encoding/binary"
	"io"
	"sync"
	"time"

	"github.com/sagernet/sing/common/buf"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
)

// All connections of a Mux.Cool client come through one reader. With a plain pipe it waited for
// each of them: one whose destination did not answer yet, or did not read, stopped all the others.
var (
	muxQueueLimit   = 512 << 10 // what one connection may hold, as in Xray
	muxStallTimeout = 10 * time.Second
)

// muxQueueCost is what a buffer costs besides its data: a client may send single bytes.
const muxQueueCost = 128

// muxQueue holds what the client sent on one connection until it is read.
type muxQueue struct {
	access  sync.Mutex
	buffers []*buf.Buffer
	queued  int
	err     error // after the buffers
	closed  bool

	readable chan struct{} // cap 1: something to read, or the end
	drained  chan struct{} // cap 1: the reader took something
	done     chan struct{}
}

func newMuxQueue() *muxQueue {
	return &muxQueue{
		readable: make(chan struct{}, 1), drained: make(chan struct{}, 1), done: make(chan struct{}),
	}
}

func muxSignal(channel chan struct{}) {
	select {
	case channel <- struct{}{}:
	default:
	}
}

// push takes data over. While the queue is full a packet is dropped, as a full socket buffer does,
// and a stream waits, which holds back the whole client: an error after muxStallTimeout.
func (q *muxQueue) push(data *buf.Buffer, packet bool) error {
	var timeout <-chan time.Time
	for {
		q.access.Lock()
		if q.closed {
			q.access.Unlock()
			data.Release()
			return io.ErrClosedPipe
		}
		if q.queued < muxQueueLimit {
			q.buffers = append(q.buffers, data)
			q.queued += data.Len() + muxQueueCost
			q.access.Unlock()
			muxSignal(q.readable)
			return nil
		}
		q.access.Unlock()
		if packet {
			data.Release()
			return nil
		}
		if timeout == nil {
			timer := time.NewTimer(muxStallTimeout)
			defer timer.Stop()
			timeout = timer.C
		}
		select {
		case <-q.drained:
		case <-q.done:
		case <-timeout:
			data.Release()
			return E.New("nothing read for ", muxStallTimeout, ", and the connections beside it waited")
		}
	}
}

func (q *muxQueue) Read(p []byte) (n int, err error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		q.access.Lock()
		if len(q.buffers) > 0 {
			first := q.buffers[0]
			n, _ = first.Read(p)
			q.queued -= n
			if first.IsEmpty() {
				q.queued -= muxQueueCost
				first.Release()
				q.buffers[0] = nil
				q.buffers = q.buffers[1:]
			}
			q.access.Unlock()
			muxSignal(q.drained)
			return n, nil
		}
		err = q.err
		closed := q.closed
		q.access.Unlock()
		if closed {
			return 0, err
		}
		select {
		case <-q.readable:
		case <-q.done:
		}
	}
}

// CloseWithError ends the queue: what is in it can still be read, then err, or io.EOF.
func (q *muxQueue) CloseWithError(err error) error {
	q.access.Lock()
	defer q.access.Unlock()
	if q.closed {
		return nil
	}
	if err == nil {
		err = io.EOF
	}
	q.closed, q.err = true, err
	close(q.done)
	return nil
}

// discard drops what is queued: the reader is gone.
func (q *muxQueue) discard() {
	q.access.Lock()
	defer q.access.Unlock()
	for _, it := range q.buffers {
		it.Release()
	}
	q.buffers, q.queued = nil, 0
}

// muxPacket is a packet as serverMuxPacketConn reads it: length, data and address. It takes data over.
func muxPacket(data *buf.Buffer, address M.Socksaddr) (*buf.Buffer, error) {
	defer data.Release()
	packet := buf.NewSize(2 + data.Len() + AddressSerializer.AddrPortLen(address))
	binary.BigEndian.PutUint16(packet.Extend(2), uint16(data.Len()))
	packet.Write(data.Bytes())
	if err := AddressSerializer.WriteAddrPort(packet, address); err != nil {
		packet.Release()
		return nil, err
	}
	return packet, nil
}
