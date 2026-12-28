package sip

import "sync"

// maxBacklog is how much may be left undone of what a peer has sent: requests of a
// connection waiting for their transaction and responses waiting for the kernel to
// take them, while the connection is read whatever the peer does; and, of one
// transaction, responses waiting for each other.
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

// backlog tells a peer that does not read from one that has much to read. The zero value
// is ready.
//
// The number of things left undone does not tell them apart: thousands of answers go at
// once when the UA has held the requests for a while. If that stopped the reading, a peer
// that writes an ACK for each message it reads, and reads nothing until the ACK has gone,
// would wait for the side that waits for it. So past the limit the connection is read on
// as long as the peer takes about as many messages as it sends of those that want an
// answer.
type backlog struct {
	mu   sync.Mutex
	left int
	// owed is how many more messages that want an answer have come than any have been
	// taken since left went over the limit: up to the limit again, for what was under way
	owed int
	goOn chan struct{} // closed when the connection may be read on; nil while nobody waits
}

// add notes a thing to be done, until done.
func (b *backlog) add() { b.move(1, 0) }

func (b *backlog) done() { b.move(-1, 0) }

// ask is add for a message of the peer that wants an answer; taken notes a message the
// peer has got, whatever it is.
func (b *backlog) ask() { b.move(1, 1) }

func (b *backlog) taken() { b.move(0, -1) }

func (b *backlog) move(left, owed int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.left += left
	b.owed += owed
	if b.left <= maxBacklog {
		b.owed = 0
	}
	if b.goOn != nil && b.owed <= maxBacklog {
		close(b.goOn)
		b.goOn = nil
	}
}

// wait returns when the connection may be read on.
func (b *backlog) wait() {
	b.mu.Lock()
	if b.owed <= maxBacklog {
		b.mu.Unlock()
		return
	}
	if b.goOn == nil {
		b.goOn = make(chan struct{})
	}
	on := b.goOn
	b.mu.Unlock()
	<-on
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
		came.backlog.ask()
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
