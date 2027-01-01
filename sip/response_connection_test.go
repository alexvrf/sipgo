package sip

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// tcpCaller is a peer over TCP: it sends requests by the connections it opens
// and listens on the port it names in Via, as RFC 3261 18.1.1 asks.
type tcpCaller struct {
	t      *testing.T
	listen net.Listener
	conn   *net.TCPConn // the one the request went by
	got    chan string  // "how: start line" of everything received
	opened atomic.Int32 // connections accepted
}

type serverRequest struct {
	req *Request
	tx  *ServerTx
}

// newTCPServer serves a transaction layer over TCP on the loopback.
func newTCPServer(t *testing.T) (addr string, requests chan serverRequest) {
	t.Helper()
	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	txl := NewTransactionLayer(tpl)
	requests = make(chan serverRequest, 8)
	txl.OnRequest(func(req *Request, tx *ServerTx) { requests <- serverRequest{req, tx} })
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan struct{})
	go func() { defer close(served); _ = tpl.ServeTCP(l) }()
	t.Cleanup(func() {
		_ = l.Close()
		<-served
		txl.Close()
		_ = tpl.Close()
	})
	return l.Addr().String(), requests
}

// listenKept listens on a port that stays taken until the end of the test, also
// while the listener is closed: a peer that "restarts" comes back to its port, and
// the kernel might have given the number to a neighbour in the meantime. A socket
// that is bound and does not listen refuses connections, and a listener with
// SO_REUSEADDR (net.Listen sets it) binds next to it.
func listenKept(t *testing.T) net.Listener {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	t.Cleanup(func() { _ = syscall.Close(fd) })
	require.NoError(t, syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1))
	require.NoError(t, syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}))
	addr, err := syscall.Getsockname(fd)
	require.NoError(t, err)
	l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", addr.(*syscall.SockaddrInet4).Port))
	require.NoError(t, err)
	return l
}

func newTCPCaller(t *testing.T, server string) *tcpCaller {
	t.Helper()
	c := &tcpCaller{t: t, got: make(chan string, 16), listen: listenKept(t)}
	conn, err := net.Dial("tcp", server)
	require.NoError(t, err)
	c.conn = conn.(*net.TCPConn)
	t.Cleanup(func() { _ = c.listen.Close(); _ = c.conn.Close() })
	go c.read(c.conn, "old")
	go c.accept()
	return c
}

func (c *tcpCaller) accept() {
	for l := c.listen; ; {
		n, err := l.Accept()
		if err != nil {
			return
		}
		c.opened.Add(1)
		c.t.Cleanup(func() { _ = n.Close() })
		go c.read(n, "new")
	}
}

func (c *tcpCaller) accepted() int { return int(c.opened.Load()) }

func (c *tcpCaller) read(conn net.Conn, how string) {
	stream := NewParser().NewSIPStream()
	buf := make([]byte, 4096)
	for r := bufio.NewReader(conn); ; {
		n, err := r.Read(buf)
		if err != nil {
			return
		}
		_ = stream.ParseSIPStream(buf[:n], func(m Message) {
			start, _, _ := strings.Cut(m.String(), "\r\n")
			c.got <- how + ": " + start
		})
	}
}

// send writes a request whose Via names the listening port; extra goes to Via.
func (c *tcpCaller) send(method, branch, extra string) {
	c.t.Helper()
	_, err := io.WriteString(c.conn, fmt.Sprintf("%s sip:b@127.0.0.1 SIP/2.0\r\n"+
		"Via: SIP/2.0/TCP %s;branch=z9hG4bK%s%s\r\nFrom: <sip:a@127.0.0.1>;tag=1\r\nTo: <sip:b@127.0.0.1>\r\n"+
		"Call-ID: %s\r\nCSeq: 1 %s\r\nContent-Length: 0\r\n\r\n", method, c.listen.Addr(), branch, extra, branch, method))
	require.NoError(c.t, err)
}

func (c *tcpCaller) next() string {
	c.t.Helper()
	select {
	case m := <-c.got:
		return m
	case <-time.After(5 * time.Second):
		c.t.Fatal("nothing has come to the caller")
		return ""
	}
}

func take(t *testing.T, requests chan serverRequest) serverRequest {
	t.Helper()
	select {
	case r := <-requests:
		return r
	case <-time.After(5 * time.Second):
		t.Fatal("the request has not come")
		return serverRequest{}
	}
}

func waitPeerGone(t *testing.T, tx *ServerTx) {
	t.Helper()
	require.Eventually(t, func() bool { return peerGone(tx.Connection()) }, 5*time.Second, time.Millisecond)
}

func (r serverRequest) respond(code int) error {
	return r.tx.Respond(NewResponseFromRequest(r.req, code, fmt.Sprint(code), nil))
}

// A caller that closed its connection while the callee was ringing gets the
// answer by a new one, opened to the port it named in Via: "If that connection is
// no longer open, the server SHOULD open a connection to the IP address in the
// "received" parameter, if present, using the port in the "sent-by" value"
// (RFC 3261 18.2.2). The response used to be written to the old connection: the
// kernel took it, the peer answered RST, and the call was lost without an error.
//
// rport changes nothing: filled in, it is the port of the closed connection.
func TestServerTxRespondsByNewConnection(t *testing.T) {
	addr, requests := newTCPServer(t)
	for _, extra := range []string{"", ";rport"} {
		t.Run("Via"+extra, func(t *testing.T) {
			caller := newTCPCaller(t, addr)
			caller.send("INVITE", "ring"+strings.Trim(extra, ";"), extra)
			invite := take(t, requests)
			require.NoError(t, invite.respond(180))
			require.Equal(t, "old: SIP/2.0 180 180", caller.next())

			require.NoError(t, caller.conn.Close())
			waitPeerGone(t, invite.tx)
			require.NoError(t, invite.respond(183))
			require.Equal(t, "new: SIP/2.0 183 183", caller.next())
			by := invite.tx.Connection()
			require.NoError(t, invite.respond(200))
			require.Equal(t, "new: SIP/2.0 200 200", caller.next())
			require.Same(t, by, invite.tx.Connection(), "every response has opened a connection of its own")
		})
	}
}

// The 200 to a CANCEL and the 487 it brings go by the new connection as well.
func TestServerTxCancelByNewConnection(t *testing.T) {
	addr, requests := newTCPServer(t)
	caller := newTCPCaller(t, addr)
	caller.send("INVITE", "cancel", "")
	invite := take(t, requests)
	require.NoError(t, invite.respond(180))
	require.Equal(t, "old: SIP/2.0 180 180", caller.next())
	require.NoError(t, caller.conn.Close())
	waitPeerGone(t, invite.tx)

	again, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	caller.conn = again.(*net.TCPConn)
	t.Cleanup(func() { _ = again.Close() })
	caller.send("CANCEL", "cancel", "")
	require.Equal(t, "new: SIP/2.0 200 OK", caller.next())
	require.Equal(t, "new: SIP/2.0 487 Request Terminated", caller.next())
}

// away takes the caller off the network the way a restart does: its connection is
// reset and nobody listens on its port. back brings it to the same port.
func (c *tcpCaller) away() {
	c.t.Helper()
	require.NoError(c.t, c.listen.Close())
	require.NoError(c.t, c.conn.SetLinger(0))
	require.NoError(c.t, c.conn.Close())
}

func (c *tcpCaller) back() {
	c.t.Helper()
	l, err := net.Listen("tcp", c.listen.Addr().String())
	require.NoError(c.t, err)
	c.listen = l
	c.t.Cleanup(func() { _ = l.Close() })
	go c.accept()
}

// A response that could not be sent leaves an INVITE transaction where it was:
// it "MUST NOT discard transaction state based only on encountering a
// non-recoverable transport error when sending a response" (RFC 6026 7.1). The 180
// of a caller that was away is lost, and the 200 sent once it is back is not. The
// transaction used to end with the 180, and the 200 had nowhere to go.
func TestServerTxOutlivesFailedResponse(t *testing.T) {
	addr, requests := newTCPServer(t)
	caller := newTCPCaller(t, addr)
	caller.send("INVITE", "away", "")
	invite := take(t, requests)
	caller.away()
	waitPeerGone(t, invite.tx)
	require.ErrorIs(t, invite.respond(180), ErrTransactionTransport)
	require.ErrorIs(t, invite.respond(200), ErrTransactionTransport)
	select {
	case <-invite.tx.Done():
		t.Fatal("the transaction is over")
	default:
	}
	require.NoError(t, invite.tx.Err())
	// "When the INVITE server transaction enters the "Accepted" state, Timer L
	// MUST be set" (RFC 6026 8.7): nothing else ends this one.
	invite.tx.mu.Lock()
	timerL := invite.tx.timer_l
	invite.tx.mu.Unlock()
	require.NotNil(t, timerL)

	caller.back()
	require.NoError(t, invite.respond(200), "the error of the previous response")
	require.Equal(t, "new: SIP/2.0 200 200", caller.next())
}

// A response sent past the transaction layer — the repeated 200 of a node that took
// the call over and never had the connection of its caller.
func TestTransportLayerWriteResponse(t *testing.T) {
	caller := &tcpCaller{t: t, got: make(chan string, 16)}
	var err error
	caller.listen, err = net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = caller.listen.Close() })
	go caller.accept()

	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	NewTransactionLayer(tpl)
	t.Cleanup(func() { _ = tpl.Close() })
	req := testCreateRequest(t, "INVITE", "sip:b@127.0.0.1", "TCP", caller.listen.Addr().String())
	req.SetTransport("TCP")
	req.SetSource("127.0.0.1:1") // the connection the request came by
	res := NewResponseFromRequest(req, 200, "OK", nil)
	from := Addr{IP: net.IPv4(127, 0, 0, 2), Port: 5060}
	require.NoError(t, tpl.WriteResponse(t.Context(), res, from))
	require.Equal(t, "new: SIP/2.0 200 OK", caller.next())
	conn, err := tpl.GetConnection("tcp", caller.listen.Addr().String())
	require.NoError(t, err, "the connection is not kept for what comes next")
	defer conn.TryClose()
	require.Equal(t, "127.0.0.2", conn.LocalAddr().(*net.TCPAddr).IP.String())
	require.NoError(t, tpl.WriteResponse(t.Context(), res, from))
	require.Equal(t, "new: SIP/2.0 200 OK", caller.next())
	require.Equal(t, 1, caller.accepted(), "each response has opened a connection of its own")

	// "SIP responses can only be sent over the existing WebSocket connection"
	// (RFC 7118 5.3)
	res.SetTransport("WS")
	require.ErrorIs(t, tpl.WriteResponse(t.Context(), res, from), errNoWayBack)
	req.SetTransport("WS")
	require.Nil(t, tpl.redialFor(req, nil))
}

// The pool hands out no connection whose reader has ended: the peer has closed
// it, the kernel still takes a write, and the message is lost without an error. A
// server transaction holding the connection keeps it open, so being closed is not
// what the pool can go by.
func TestPoolHandsOutNoConnectionWithoutReader(t *testing.T) {
	for _, live := range []bool{true, false} {
		conn, peer := net.Pipe()
		t.Cleanup(func() { _, _ = conn.Close(), peer.Close() })
		c := &TCPConnection{Conn: conn, refcount: 1}
		pool := newConnectionPool()
		pool.Add("192.0.2.1:5060", c)
		c.peerGone.Store(!live)
		if got := pool.Get("192.0.2.1:5060"); (got != nil) != live {
			t.Errorf("connection being read: %v, handed out: %v", live, got != nil)
		}
	}
}
