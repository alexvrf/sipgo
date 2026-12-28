package sip

import "sync"

// maxBacklog is how much may be left undone of what a peer has sent: requests of a
// connection waiting for their transaction and responses waiting for the kernel to
// take them, while the connection is still read; and, of one transaction, responses
// waiting for each other.
//
// A peer that sends and does not read what it is answered used to fill the memory: a
// goroutine with its request and its transaction for every message, as fast as they
// came. The kernel does not end such a connection. TCP_USER_TIMEOUT counts from the last
// thing heard, and every segment of a peer that goes on sending puts it off.
//
// So the connection is not read either, the way TCP itself treats a slow reader. The
// window of the peer closes, it falls silent, and the kernel does the rest. The connection
// is not closed by the count: a peer that has only been slow gets every answer.
const maxBacklog = 64

// backlog counts what is left undone of what the peer of a connection has sent. The
// zero value is ready.
//
// The requests of this side are not in it. If those stopped the reading, a peer that
// writes an answer to each message it reads, and reads nothing until the answer has gone,
// would wait for the side that waits for it.
type backlog struct {
	mu   sync.Mutex
	left int
	few  chan struct{} // closed when little is left again; nil while nobody waits
}

func (b *backlog) add() {
	b.mu.Lock()
	b.left++
	b.mu.Unlock()
}

func (b *backlog) done() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.left--; b.left <= maxBacklog && b.few != nil {
		close(b.few)
		b.few = nil
	}
}

// wait returns when the connection may be read on.
func (b *backlog) wait() {
	b.mu.Lock()
	if b.left <= maxBacklog {
		b.mu.Unlock()
		return
	}
	if b.few == nil {
		b.few = make(chan struct{})
	}
	few := b.few
	b.mu.Unlock()
	<-few
}

// handleResponseAdmitted passes a response to its transaction, or to the UA when there is
// none. The handler of the UA may write to the peer, an ACK for a repeated 2xx most of all,
// so such a response counts like a request.
func (txl *TransactionLayer) handleResponseAdmitted(res *Response, tx *ClientTx) {
	came := res.came
	res.came = nil
	switch {
	case tx != nil:
		if !tx.admit(res) {
			return
		}
		go func() {
			defer tx.admitted()
			txl.handleResponseBackground(res)
		}()
	case came != nil:
		came.backlog.add()
		go func() {
			defer came.backlog.done()
			txl.handleResponseBackground(res)
		}()
	default:
		go txl.handleResponseBackground(res)
	}
}

// admit reports whether a response may wait for its turn in the transaction. One that is
// stuck, writing an ACK to a peer that does not read, would collect every repeat of the
// 2xx until Timer M. The reading does not stop for it: what the transaction waits for may
// be another peer, the caller this one rings for. The first final response is always let
// in: over a stream nobody repeats a refusal (RFC 3261 17.2.1, Timer G).
func (tx *ClientTx) admit(res *Response) bool {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	first := !res.IsProvisional() && !tx.final
	if tx.waiting >= maxBacklog && !first {
		return false
	}
	tx.final = tx.final || first
	tx.waiting++
	return true
}

func (tx *ClientTx) admitted() {
	tx.mu.Lock()
	tx.waiting--
	tx.mu.Unlock()
}
