package sip

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// hold gives the transaction layer a reference to the connection a request was read
// from. It is taken in the goroutine that reads the connection, which has one of its
// own: after that goroutine is gone there may be nothing left to refer to.
//
// Until the layer is through with the request, or has a transaction for it, the request
// is in the backlog of the connection.
func (c *TCPConnection) hold(req *Request) {
	switch {
	case c == nil:
		return
	case req.IsAck():
		c.backlog.add()
	default:
		c.backlog.ask()
	}
	c.Ref(1)
}

func (c *TCPConnection) release() {
	if c != nil {
		c.backlog.done()
		_, _ = c.TryClose()
	}
}

// connectionOf returns the connection for the server transaction of req, with a
// reference to it: the one the request was read from, came, or, when the transport
// does not say, the one the transport layer finds.
//
// Over a stream it is came even when the peer has closed it by now. "The response
// MUST be sent using the existing connection to the source of the original request
// that created the transaction, if that connection is still open" (RFC 3261 18.2.2),
// and when it is not, the transaction looks for another one (ServerTx.writeResponse).
// The connection used to be looked for by the address the request came from, and
// that is late: the request is handled in a goroutine of its own, and a peer that
// sends its last message and closes is gone from the pool by then. The layer opened a
// connection to the port in Via, failed, and dropped the request itself. A BYE was
// lost that way with the call left up, an ACK with the call torn down for the lack of
// one, — whenever nobody listens on that port, and a peer behind a NAT never does.
func (txl *TransactionLayer) connectionOf(req *Request, came *TCPConnection) (Connection, error) {
	if came != nil {
		came.backlog.done()
		return came, nil
	}
	// Connections are singleflight operations
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return txl.tpl.serverRequestConnection(ctx, req)
}

// cancel answers a CANCEL that matches tx with ok and passes it on. It releases came,
// the connection the CANCEL was read from.
//
// The answer goes by that connection. The one of the INVITE is not a substitute: the
// caller may well have opened another one because that is lost, and the answer went to
// the port in Via then. When nobody was there, the 200 failed and took the CANCEL
// along: the callee went on ringing with nobody to talk to.
//
// So a 200 that could not be sent does not hold the CANCEL up. What takes a new
// connection is sent after it: opening one to a host that does not answer takes
// seconds.
func (txl *TransactionLayer) cancel(tx *ServerTx, req *Request, ok *Response, came *TCPConnection) error {
	defer came.release()
	var unsent error
	switch {
	case came == nil:
		unsent = tx.writeResponse(ok)
	case came.PeerGone():
		unsent = errors.New("the peer has closed the connection")
	default:
		unsent = came.WriteMsg(ok)
	}
	// Now let the FSM terminate the INVITE transaction (sends 487)
	err := tx.Receive(req)
	if unsent != nil && came != nil {
		redial := txl.tpl.redialFor(req, came)
		var next Connection
		next, unsent = sendResponse(ok, came, func() (Connection, error) { return redial(ok) })
		if next != nil {
			_, _ = next.TryClose()
		}
	}
	if unsent != nil {
		txl.log.Debug("200 for CANCEL not sent", "error", unsent, "req", req.Short())
	}
	if err != nil {
		return fmt.Errorf("failed to receive req: %w", err)
	}
	return nil
}
