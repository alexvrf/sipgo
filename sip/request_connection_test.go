package sip

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// resetStream is a TCP connection the peer has reset while the reader here is
// yet to find out: a write fails, and reading still waits.
type resetStream struct {
	net.Conn
	err    error
	once   sync.Once
	closed chan struct{}
}

func (c *resetStream) Write([]byte) (int, error) {
	return 0, &net.OpError{Op: "write", Net: "tcp", Err: c.err}
}

func (c *resetStream) Read([]byte) (int, error) { <-c.closed; return 0, net.ErrClosed }

func (c *resetStream) Close() error {
	c.once.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

// tcpCallee is a peer requests go to: it refuses an INVITE and answers the rest.
type tcpCallee struct {
	listen net.Listener
	got    chan string // methods, in the order of arrival
}

func newTCPCallee(t *testing.T) *tcpCallee {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &tcpCallee{listen: l, got: make(chan string, 16)}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = c.Close() })
			go p.serve(c)
		}
	}()
	return p
}

func (p *tcpCallee) serve(c net.Conn) {
	stream, buf := NewParser().NewSIPStream(), make([]byte, 4096)
	for {
		n, err := c.Read(buf)
		if err != nil {
			return
		}
		_ = stream.ParseSIPStream(buf[:n], func(m Message) {
			req, ok := m.(*Request)
			if !ok {
				return
			}
			code := 200
			if req.IsInvite() {
				code = 486
			}
			if !req.IsAck() {
				_, _ = c.Write([]byte(NewResponseFromRequest(req, code, "answer", nil).String()))
			}
			p.got <- string(req.Method)
		})
	}
}

func (p *tcpCallee) next(t *testing.T) string {
	t.Helper()
	select {
	case m := <-p.got:
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("nothing has come to the callee")
		return ""
	}
}

// newTCPClient is a transaction layer whose pooled connection to the peer fails
// every write with err.
func newTCPClient(t *testing.T, peer string, err error) (*TransactionLayer, *TCPConnection) {
	t.Helper()
	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	txl := NewTransactionLayer(tpl)
	c, dialErr := net.Dial("tcp", peer)
	require.NoError(t, dialErr)
	pooled := tpl.tcp.initConnection(&resetStream{Conn: c, err: err, closed: make(chan struct{})}, peer, tpl.handleMessage)
	t.Cleanup(func() { txl.Close(); _ = tpl.Close() })
	return txl, pooled.(*TCPConnection)
}

// pooledTo is the connection the next request to the peer would go by.
func pooledTo(txl *TransactionLayer, peer *tcpCallee) Connection {
	return txl.tpl.tcp.pool.getUnref(peer.listen.Addr().String())
}

func tcpRequest(t *testing.T, method RequestMethod, peer string) *Request {
	t.Helper()
	var to Uri
	require.NoError(t, ParseUri("sip:b@"+peer, &to))
	req := NewRequest(method, to)
	branch := GenerateBranch()
	params := NewParams()
	params.Add("branch", branch)
	req.AppendHeader(&ViaHeader{ProtocolName: "SIP", ProtocolVersion: "2.0", Transport: "TCP",
		Host: "127.0.0.1", Port: 5060, Params: params})
	from := NewParams()
	from.Add("tag", "1")
	req.AppendHeader(&FromHeader{Address: Uri{Scheme: "sip", User: "a", Host: "127.0.0.1"}, Params: from})
	req.AppendHeader(&ToHeader{Address: to})
	id := CallIDHeader(branch)
	req.AppendHeader(&id)
	req.AppendHeader(&CSeqHeader{SeqNo: 1, MethodName: method})
	req.SetTransport("TCP")
	req.SetDestination(peer)
	req.SetBody(nil)
	return req
}

// The peer has reset the pooled connection, and its reader is yet to find out. The
// request goes by a new one: "another connection MAY be opened and used"
// (RFC 3261 18.1.1). It used to fail with the error of the old connection, although
// the peer was there. The transaction goes on over the new connection — the ACK to
// a refusal goes by it.
func TestClientTxRequestByNewConnection(t *testing.T) {
	for _, werr := range []error{syscall.ECONNRESET, syscall.EPIPE, syscall.ETIMEDOUT, os.ErrDeadlineExceeded} {
		for method, code := range map[RequestMethod]int{INVITE: 486, OPTIONS: 200, BYE: 200} {
			t.Run(string(method)+" "+werr.Error(), func(t *testing.T) {
				peer := newTCPCallee(t)
				txl, old := newTCPClient(t, peer.listen.Addr().String(), werr)

				tx, err := txl.Request(context.Background(), tcpRequest(t, method, peer.listen.Addr().String()))
				require.NoError(t, err)
				defer tx.Terminate()
				select {
				case res := <-tx.Responses():
					require.Equal(t, code, res.StatusCode)
				case <-time.After(5 * time.Second):
					t.Fatal("no response")
				}
				require.Equal(t, string(method), peer.next(t))
				if method == INVITE {
					require.Equal(t, "ACK", peer.next(t))
				}

				now := tx.Connection()
				require.NotSame(t, old, now)
				require.Same(t, now, pooledTo(txl, peer), "the next request goes by the new connection too")
				// what the transaction and the pool held of the dead one is released:
				// only its reader still has it
				require.Equal(t, 1+TransportIdleConnection, old.Ref(0))
			})
		}
	}
}

// An ACK to a 2xx is sent past the transaction layer (RFC 3261 13.2.2.4) and goes
// by a new connection the same way.
func TestWriteMsgRequestByNewConnection(t *testing.T) {
	peer := newTCPCallee(t)
	txl, old := newTCPClient(t, peer.listen.Addr().String(), syscall.ECONNRESET)
	require.NoError(t, txl.tpl.WriteMsg(tcpRequest(t, ACK, peer.listen.Addr().String())))
	require.Equal(t, "ACK", peer.next(t))
	now := pooledTo(txl, peer)
	require.NotSame(t, old, now)
	for _, c := range []Connection{old, now} { // the pool's and the reader's are left
		require.Equal(t, 1+TransportIdleConnection, c.Ref(0))
	}
}

// The peer is not there at all: the request fails, and the error names both
// connections.
func TestClientTxRequestPeerIsAway(t *testing.T) {
	peer := newTCPCallee(t)
	txl, _ := newTCPClient(t, peer.listen.Addr().String(), syscall.ECONNRESET)
	require.NoError(t, peer.listen.Close())

	_, err := txl.Request(context.Background(), tcpRequest(t, INVITE, peer.listen.Addr().String()))
	require.ErrorIs(t, err, ErrTransactionTransport)
	require.ErrorIs(t, err, syscall.ECONNRESET)
	require.ErrorIs(t, err, syscall.ECONNREFUSED)
	txl.clientTransactions.lock()
	defer txl.clientTransactions.unlock()
	require.Empty(t, txl.clientTransactions.items, "the transaction is left in the layer")
}

// A connection closed on this side was closed on purpose, and no other is opened:
// a node whose address has moved to another one has nothing to say by it.
func TestClientTxRequestConnectionClosedHere(t *testing.T) {
	peer := newTCPCallee(t)
	txl, old := newTCPClient(t, peer.listen.Addr().String(), net.ErrClosed)
	for _, send := range []func() error{
		func() error {
			_, err := txl.Request(context.Background(), tcpRequest(t, OPTIONS, peer.listen.Addr().String()))
			return err
		},
		func() error { return txl.tpl.WriteMsg(tcpRequest(t, ACK, peer.listen.Addr().String())) },
	} {
		require.ErrorIs(t, send(), net.ErrClosed)
	}
	require.False(t, old.PeerGone())
	require.Same(t, old, pooledTo(txl, peer))
	select {
	case m := <-peer.got:
		t.Fatalf("%s went out by a new connection", m)
	case <-time.After(50 * time.Millisecond):
	}
}

// The reader of a connection ends whichever side has closed it. A transaction that
// was given one before the close tells the two apart: it opens another connection
// only in place of what the peer closed.
func TestClientTxRequestConnectionWithoutReader(t *testing.T) {
	for name, byPeer := range map[string]bool{"closed by the peer": true, "closed here": false} {
		t.Run(name, func(t *testing.T) {
			tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
			defer tpl.Close()
			l, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			defer l.Close()
			own, err := net.Dial("tcp", l.Addr().String())
			require.NoError(t, err)
			peer, err := l.Accept()
			require.NoError(t, err)
			defer peer.Close()
			ended := make(chan struct{})
			tpl.tcp.onConnClose = func(Connection) { close(ended) }
			c := tpl.tcp.initConnection(own, l.Addr().String(), tpl.handleMessage).(*TCPConnection)
			c.Ref(1) // of the transaction

			next := &refusingConn{answer: func() {}}
			tx := NewClientTx("no reader", tcpRequest(t, OPTIONS, l.Addr().String()), c, slog.New(slog.NewTextHandler(io.Discard, nil)))
			defer tx.Terminate()
			tx.redial = func() (Connection, error) { return next, nil }
			if byPeer {
				_ = peer.Close()
			} else {
				_ = c.Close()
			}
			select {
			case <-ended:
			case <-time.After(5 * time.Second):
				t.Fatal("the reader goes on")
			}
			require.Equal(t, byPeer, c.PeerGone())

			err = tx.Init()
			if byPeer {
				require.NoError(t, err)
				require.Len(t, next.sent, 1)
				return
			}
			require.ErrorIs(t, err, net.ErrClosed)
			require.Empty(t, next.sent)
		})
	}
}

// Over UDP a failed write is not repeated: there is no connection to replace, and
// the transaction has its own retransmissions.
func TestClientTxRequestOverUDPNotRedialed(t *testing.T) {
	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	defer tpl.Close()
	req := tcpRequest(t, OPTIONS, "127.0.0.1:5060")
	req.SetTransport("UDP")
	require.Nil(t, tpl.redialRequest(context.Background(), req))
	req.SetTransport("TLS")
	require.NotNil(t, tpl.redialRequest(context.Background(), req))
}

// refusingConn is a connection whose peer refuses the request before the write of
// it returns.
type refusingConn struct {
	answer func() // called once, on the first request

	mu   sync.Mutex
	sent []Message
}

func (c *refusingConn) WriteMsg(msg Message) error {
	c.mu.Lock()
	c.sent = append(c.sent, msg)
	first := len(c.sent) == 1
	c.mu.Unlock()
	if first {
		done := make(chan struct{})
		go func() { defer close(done); c.answer() }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			panic("the response is not taken while the request is being written")
		}
	}
	return nil
}

func (c *refusingConn) acks() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, m := range c.sent {
		if r, ok := m.(*Request); ok && r.IsAck() {
			n++
		}
	}
	return n
}

func (c *refusingConn) LocalAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5060}
}
func (c *refusingConn) Ref(int) int            { return 1 }
func (c *refusingConn) TryClose() (int, error) { return 1, nil }
func (c *refusingConn) Close() error           { return nil }

// redialed is a client transaction for an INVITE whose first connection is dead
// and whose second is next, which refuses the call before the write of the request
// has returned.
func redialed(t *testing.T, next *refusingConn) *ClientTx {
	t.Helper()
	req := testCreateRequest(t, "INVITE", "sip:b@127.0.0.99:5060", "TCP", "127.0.0.2:5060")
	c, far := net.Pipe()
	t.Cleanup(func() { _ = c.Close(); _ = far.Close() })
	dead := &TCPConnection{Conn: &resetStream{Conn: c, err: syscall.ECONNRESET, closed: make(chan struct{})}, refcount: 2}
	tx := NewClientTx("redialed", req, dead, slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(tx.Terminate)
	tx.redial = func() (Connection, error) { return next, nil }
	next.answer = func() { tx.Receive(NewResponseFromRequest(req, 486, "Busy Here", nil)) }
	go func() {
		for {
			select {
			case <-tx.Responses():
			case <-tx.Done():
				return
			}
		}
	}()
	return tx
}

// The response may be read while the request is still being written: by then the
// transaction has the new connection, and the ACK goes by it.
func TestClientTxRefusedWhileRequestIsWritten(t *testing.T) {
	next := &refusingConn{}
	require.NoError(t, redialed(t, next).Init())
	require.Equal(t, 1, next.acks())
}

// The transaction ended while the new connection was being opened: its request
// does not go out.
func TestClientTxOverBeforeRequestIsRepeated(t *testing.T) {
	next := &refusingConn{}
	tx := redialed(t, next)
	tx.redial = func() (Connection, error) { tx.Terminate(); return next, nil }
	require.ErrorIs(t, tx.Init(), syscall.ECONNRESET)
	require.Empty(t, next.sent)
}
