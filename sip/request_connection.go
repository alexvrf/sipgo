package sip

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"
)

var errPeerGone = errors.New("the peer has closed the connection")

// writeRequestTo writes req to c. dead is a connection that failed it by itself:
// the peer closed or reset it, or stopped answering. The pool does not hand such
// a one out any more.
//
// The request may go by another connection then, and there will be no second copy
// of it: a write that failed did not hand the whole message over, and a stream cut
// short carries no message.
//
// A connection closed on this side is not a dead one. It was closed on purpose —
// the transport is shutting down, or the address has moved to another node
// (DropStreams), — and whoever did it wants no other in its place.
func writeRequestTo(c Connection, req *Request) (dead bool, err error) {
	if peerGone(c) {
		return true, errPeerGone
	}
	err = c.WriteMsg(req)
	stream, ok := c.(*TCPConnection) // TLS as well
	if err == nil || !ok || errors.Is(err, net.ErrClosed) {
		return false, err
	}
	stream.peerGone.Store(true) // whoever waits by it is told by its reader
	return true, err
}

// writeRequest sends the request of the transaction on the connection it was
// given or, when that one turns out to be dead, on another one, which the
// transaction keeps from then on.
//
// A pooled connection outlives its peer for a moment: the peer has reset it, and
// the reader here is yet to find out. The request met the error and was lost with
// a peer that is there: a call to a partner that has just restarted failed.
// "If a request is destined to an IP address, port, and transport to which an
// existing connection is open, it is RECOMMENDED that this connection be used to
// send the request, but another connection MAY be opened and used"
// (RFC 3261 18.1.1); the failure is reported (17.1.4, 18.4) when that one fails too.
func (tx *ClientTx) writeRequest() error {
	dead, err := writeRequestTo(tx.Connection(), tx.origin)
	if !dead || tx.redial == nil {
		return err
	}
	next, dialErr := tx.redial()
	if dialErr != nil {
		return fmt.Errorf("%w; a new connection: %w", err, dialErr)
	}
	// Before the write, not after: the response may be read while the write has
	// not returned yet, and the ACK to a refusal goes by the connection the
	// transaction has.
	if !tx.replaceConnection(next) {
		return err // the transaction is over
	}
	return next.WriteMsg(tx.origin)
}

// redialRequest is how a client transaction gets a connection in place of a dead
// one. Nil over a transport whose connections do not die under a request.
func (l *TransportLayer) redialRequest(ctx context.Context, req *Request) func() (Connection, error) {
	if network := NetworkToLower(req.Transport()); network != "tcp" && network != "tls" {
		return nil
	}
	// Of a copy: the address goes into the request, and this one is being read
	return func() (Connection, error) { return l.ClientRequestConnection(ctx, req.Clone()) }
}

// lost marks a connection that has ended by itself: the peer has closed it, it broke,
// or what comes by it makes no messages any more. One closed on this side is not lost.
func (c *TCPConnection) lost() {
	c.peerGone.Store(true)
	if c.end != nil {
		c.end()
	}
}

// afterLoss has f called in a goroutine of its own once the connection is lost — now, if
// it already is. The stop is that of context.AfterFunc.
func (c *TCPConnection) afterLoss(f func()) (stop func() bool) {
	if c.alive == nil {
		return func() bool { return true }
	}
	return context.AfterFunc(c.alive, f)
}

// watchConnection has connectionLost called when the connection the request went by is
// lost. Nothing is watched over a transport whose connections are not opened anew, and
// in a layer that ends its transactions then (WithTransactionLayerTerminateOnConnClose).
func (tx *ClientTx) watchConnection() {
	c, ok := tx.Connection().(*TCPConnection) // TLS as well
	if !ok || tx.redial == nil || tx.ctx == nil {
		return
	}
	stop := c.afterLoss(tx.connectionLost)
	tx.mu.Lock()
	tx.unwatch = stop
	over := tx.closed
	tx.mu.Unlock()
	if over {
		stop()
	}
}

// noteResponse notes a response as it comes, ahead of the state machine: the connection
// may be lost right behind it. It is one after which the request is not retransmitted
// over UDP either: any for an INVITE (RFC 3261 17.1.1.2), a final one for the rest
// (17.1.2.2).
func (tx *ClientTx) noteResponse(res *Response) {
	if res.IsProvisional() && !tx.origin.IsInvite() {
		return
	}
	tx.mu.Lock()
	tx.answered = true
	tx.mu.Unlock()
}

// noteResponse has the transaction know of its response before anything more is read
// from the connection, its end included.
func (txl *TransactionLayer) noteResponse(res *Response) {
	key, err := ClientTxKeyMake(res)
	if err != nil {
		return
	}
	if tx, ok := txl.getClientTx(key); ok {
		tx.noteResponse(res)
	}
}

// unanswered reports a request that is still waiting for its answer, and whose sender is.
func (tx *ClientTx) unanswered() bool {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return !tx.answered && !tx.closed && tx.ctx.Err() == nil
}

// connectionLost sends the request once more, by another connection: the one it went by
// was lost before any answer.
//
// A peer that has restarted, or whose address has moved to another host, answers with a
// reset what comes by a connection it does not know. The write succeeds then: the kernel
// takes the request, and the reset comes a round trip later. The request was gone, and
// nobody sent it again — a reliable transport has no Timer A (RFC 3261 17.1.1.2), — so
// the transaction waited out its Timer B for a peer that was there all along.
//
// The copy carries the same branch: a peer that did get the first one takes it for a
// retransmission (17.2.3).
//
// What happens when that is lost too, or there is no connection to be had, depends on
// whether the request may go elsewhere. Outside a dialog it may, and the failure is
// reported (17.1.4, 18.4), once the peer has had the time to come back with a response by
// a connection of its own (18.2.2). Within a dialog there is one place to go to, and the
// price of a failure is a live call, or one left hanging at the peer: the request is sent
// again at the pace of Timer E until the transaction times out, as it would be over UDP.
func (tx *ClientTx) connectionLost() {
	to := tx.origin.To()
	inDialog := to != nil && to.Params.Has("tag")
	for tx.unanswered() {
		if tx.repeats > 0 {
			if !tx.pause(min(T1<<min(tx.repeats-1, 8), T2)) || !tx.unanswered() {
				return
			}
			if !inDialog {
				tx.transportFailed(errPeerGone)
				return
			}
		}
		tx.repeats++
		next, err := tx.redial()
		switch {
		case err == nil:
		case tx.ctx.Err() != nil:
			return // the sender has left; the response may still come
		case inDialog && !closedHere(err):
			continue
		default:
			tx.transportFailed(err)
			return
		}
		if !tx.unanswered() {
			_, _ = next.TryClose()
			return
		}
		if tx.replaceConnection(next) {
			tx.spinFsm(client_input_timer_a)
			tx.watchConnection()
		}
		return
	}
}

// transportFailed ends the transaction with a transport error.
func (tx *ClientTx) transportFailed(err error) {
	tx.spinFsmWithError(client_input_transport_err, wrapTransportError(fmt.Errorf("request on a new connection: %w", err)))
}

// pause waits for d, and returns false if there is nothing to wait for any more.
func (tx *ClientTx) pause(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-tx.done:
	case <-tx.ctx.Done():
	}
	return false
}

// closedHere: the connection, or the transport with it, was closed on this side.
func closedHere(err error) bool {
	return errors.Is(err, net.ErrClosed) || errors.Is(err, ErrTransportClosed)
}

// writeRequest is the same for a request sent past the transaction layer, such as the ACK
// to a 2xx. It returns the connection the request went by, which the caller does not hold.
func (l *TransportLayer) writeRequest(ctx context.Context, req *Request, conn Connection) (Connection, error) {
	dead, err := writeRequestTo(conn, req)
	if !dead {
		return conn, err
	}
	next, dialErr := l.ClientRequestConnection(ctx, req)
	if dialErr != nil {
		return nil, fmt.Errorf("%w; a new connection: %w", err, dialErr)
	}
	defer next.TryClose()
	return next, next.WriteMsg(req)
}

// WriteRequest sends a request the way WriteMsg does, past the transaction layer, for one
// who keeps the transaction himself: a node that goes on with the calls of another has
// the request, but no ClientTx that sent it.
//
// He has no connection either, and so cannot tell a request that is on its way from one
// lost with the connection it went by (see connectionLost). Lost is called when that
// happens, in a goroutine of its own, and at most once. The end of a connection closed on
// this side is no loss, and nothing is lost over a transport whose connections are not
// opened anew.
//
// Stop ends the watching. Whoever has got his answer calls it: a connection lives for
// days, and holds what lost refers to.
func (l *TransportLayer) WriteRequest(ctx context.Context, req *Request, lost func()) (stop func() bool, err error) {
	conn, err := l.ClientRequestConnection(ctx, req)
	if err != nil {
		return nil, err
	}
	defer conn.TryClose()
	by, err := l.writeRequest(ctx, req, conn)
	if err != nil {
		return nil, err
	}
	stream, ok := by.(*TCPConnection) // TLS as well
	if !ok {
		return func() bool { return false }, nil
	}
	return stream.afterLoss(lost), nil
}
