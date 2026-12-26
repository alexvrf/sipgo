package sip

import (
	"context"
	"errors"
	"fmt"
	"net"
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
// A connection closed on this side is not a dead one, though its reader has ended
// too. It was closed on purpose — the transport is shutting down, or the address
// has moved to another node (DropStreams), — and whoever did it wants no other in
// its place. It cannot be closed for want of references: the caller holds one.
func writeRequestTo(c Connection, req *Request) (dead bool, err error) {
	stream, ok := c.(*TCPConnection) // TLS as well
	if ok && stream.PeerGone() && !stream.Closed() {
		return true, errPeerGone
	}
	err = c.WriteMsg(req)
	if err == nil || !ok || errors.Is(err, net.ErrClosed) {
		return false, err
	}
	stream.peerGone.Store(true)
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
	return func() (Connection, error) { return l.ClientRequestConnection(ctx, req) }
}

// writeRequest is the same for a request sent past the transaction layer: the ACK
// to a 2xx.
func (l *TransportLayer) writeRequest(ctx context.Context, req *Request, conn Connection) error {
	dead, err := writeRequestTo(conn, req)
	if !dead {
		return err
	}
	next, dialErr := l.ClientRequestConnection(ctx, req)
	if dialErr != nil {
		return fmt.Errorf("%w; a new connection: %w", err, dialErr)
	}
	defer next.TryClose()
	return next.WriteMsg(req)
}
