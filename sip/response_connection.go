package sip

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"
)

// responseDialTimeout bounds opening a connection for a response. A server
// transaction spends it with its state machine locked: the next response, an ACK
// and a CANCEL wait behind it.
const responseDialTimeout = 5 * time.Second

// errNoWayBack: over WebSocket "SIP responses can only be sent over the existing
// WebSocket connection" (RFC 7118 5.3).
var errNoWayBack = errors.New("the connection of the request is gone, and this transport opens no other")

// WriteResponse sends a response over TCP or TLS on the connection its request
// came by or, when that one is gone, on another one: "If that connection is no
// longer open, the server SHOULD open a connection to the IP address in the
// "received" parameter, if present, using the port in the "sent-by" value, or the
// default port for that transport, if no port is specified" (RFC 3261 18.2.2).
// The client expects it: "the transport layer MUST also be prepared to receive an
// incoming connection on the source IP address from which the request was sent
// and port number in the "sent-by" field" (18.1.1).
//
// It is for a response sent past the transaction layer; a server transaction does
// the same on its own.
//
// laddr is the address to open the connection from; its port is not looked at.
func (l *TransportLayer) WriteResponse(ctx context.Context, res *Response, laddr Addr) error {
	conn, err := l.GetConnection(res.Transport(), res.Destination())
	if err != nil {
		conn = nil // none: see below
	}
	next, err := sendResponse(res, conn, func() (Connection, error) {
		ctx, cancel := context.WithTimeout(ctx, responseDialTimeout)
		defer cancel()
		return l.responseConnection(ctx, res, laddr)
	})
	for _, c := range []Connection{conn, next} {
		if c != nil {
			_, _ = c.TryClose()
		}
	}
	if err != nil {
		return wrapTransportError(err)
	}
	return nil
}

// sendResponse writes res to conn, which may be nil, or to the connection dial
// opens; that one is returned, along with the reference to it.
func sendResponse(res *Response, conn Connection, dial func() (Connection, error)) (Connection, error) {
	var werr error
	if conn != nil && !peerGone(conn) {
		if werr = conn.WriteMsg(res); werr == nil {
			return nil, nil
		}
	}
	next, err := dial()
	if err != nil {
		// A peer may have closed only its own side: it still reads this one.
		if conn != nil && werr == nil && conn.WriteMsg(res) == nil {
			return nil, nil
		}
		return nil, fmt.Errorf("response on a new connection: %w", errors.Join(err, werr))
	}
	return next, next.WriteMsg(res)
}

// responseConnection returns a connection to where the request of res came from,
// at the port its sender named in Via, — a pooled one or a new one.
//
// The address is the source of the request, which is what "received" stands for,
// and not the parameter itself: a sender could write any there and have the node
// open connections wherever it is told. For the same reason sent-by is not tried
// after a failure (RFC 3263 5). rport is not looked at: over TCP it is the port of
// the connection that is gone.
func (l *TransportLayer) responseConnection(ctx context.Context, res *Response, laddr Addr) (Connection, error) {
	network := NetworkToLower(res.Transport())
	if network != "tcp" && network != "tls" {
		return nil, fmt.Errorf("%s: %w", network, errNoWayBack)
	}
	via := res.Via()
	if via == nil {
		return nil, errors.New("no Via Header present")
	}
	host, _, err := ParseAddr(res.Destination())
	if err != nil {
		return nil, fmt.Errorf("source of the request %q: %w", res.Destination(), err)
	}
	port := via.Port
	if port <= 0 {
		port = DefaultPort(network)
	}
	var raddr Addr
	if err := l.resolveRemoteAddr(ctx, network, uriNetIP(host), port, "sip", &raddr); err != nil {
		return nil, err
	}
	laddr.Port = 0
	return l.getTransport(network).CreateConnection(ctx, laddr, raddr, l.handleMessage)
}

// peerGone reports whether reading c ended: the peer closed the connection, or it
// broke. The kernel may still take a write to it, but nobody is there to read, and
// the message is lost without an error.
func peerGone(c Connection) bool {
	g, ok := c.(interface{ PeerGone() bool })
	return ok && g.PeerGone()
}

// redialFor is how a server transaction gets a connection in place of conn, from
// the same local address. Nil over a transport that opens none.
func (l *TransportLayer) redialFor(req *Request, conn Connection) func(res *Response) (Connection, error) {
	if network := NetworkToLower(req.Transport()); network != "tcp" && network != "tls" {
		return nil
	}
	return func(res *Response) (Connection, error) {
		ctx, cancel := context.WithTimeout(context.Background(), responseDialTimeout)
		defer cancel()
		var laddr Addr
		if a, ok := conn.LocalAddr().(*net.TCPAddr); ok {
			laddr = Addr{IP: a.IP, Zone: a.Zone}
		}
		return l.responseConnection(ctx, res, laddr)
	}
}

// writeResponse sends res by the connection of the transaction or, when that one
// is gone, by a new one, which the transaction keeps from then on.
//
// Without it a call was lost with the connection it came by: a caller that closed
// it while the phone was ringing never got the 200, and neither did one whose
// network was away for longer than the kernel keeps an unanswered connection.
func (tx *ServerTx) writeResponse(res *Response) error {
	conn := tx.Connection()
	if tx.redial == nil {
		return conn.WriteMsg(res)
	}
	next, err := sendResponse(res, conn, func() (Connection, error) { return tx.redial(res) })
	if next != nil {
		tx.replaceConnection(next)
	}
	return err
}

// replaceConnection gives the transaction another connection and releases the one
// it had — or releases the new one and returns false, if the transaction is over
// by now.
func (tx *baseTx) replaceConnection(next Connection) bool {
	tx.mu.Lock()
	taken := !tx.closed
	old := next
	if taken {
		old, tx.conn = tx.conn, next
	}
	tx.mu.Unlock()
	if old != nil {
		if _, err := old.TryClose(); err != nil {
			tx.log.Debug("Closing connection returned error", "error", err, "tx", tx.Key())
		}
	}
	return taken
}

// outlivesSendError reports whether the transaction goes on after a response that
// could not be sent. An INVITE one does: it "MUST NOT discard transaction state
// based only on encountering a non-recoverable transport error when sending a
// response" (RFC 6026 7.1); "Timers will eventually cause it to transition to the
// "Terminated" state". So a ringing call outlives an outage: the 180 of that
// minute is lost, and the 200 after it is not.
//
// RFC 6026 8.8 asks the same of the other transactions; these end as they did
// upstream. A repeated request finds none and is refused by the CSeq of its dialog.
func (tx *ServerTx) outlivesSendError() bool { return tx.origin.IsInvite() }

// spinFsmRespond is spinFsmWithResponse that also returns what this response of a
// surviving transaction failed with.
func (tx *ServerTx) spinFsmRespond(in fsmInput, res *Response) error {
	tx.fsmMu.Lock()
	defer tx.fsmMu.Unlock()
	tx.fsmResp, tx.sendErr = res, nil
	tx.spinFsmUnsafe(in)
	if tx.fsmErr != nil {
		return tx.fsmErr
	}
	return tx.sendErr
}
