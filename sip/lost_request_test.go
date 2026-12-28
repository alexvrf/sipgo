package sip

import (
	"context"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
	"weak"

	"github.com/stretchr/testify/require"
)

// flakyPeer is a peer that keeps losing connections. What it does to a request is told
// by the script, a step per connection, the last one for all that follow.
type flakyPeer struct {
	addr string
	got  chan string // requests as they came
}

type step func(c net.Conn, req *Request)

func newFlakyPeer(t *testing.T, script ...step) *flakyPeer {
	t.Helper()
	p, l := listenFlaky(t)
	p.serve(t, l, script...)
	return p
}

// newPeerThatLeaves is one that after the script loses the connection of the next request
// and takes no more of them.
func newPeerThatLeaves(t *testing.T, script ...step) *flakyPeer {
	t.Helper()
	p, l := listenFlaky(t)
	p.serve(t, l, append(script, func(c net.Conn, req *Request) { _ = l.Close(); reset(c, req) })...)
	return p
}

func listenFlaky(t *testing.T) (*flakyPeer, net.Listener) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	return &flakyPeer{addr: l.Addr().String(), got: make(chan string, 64)}, l
}

func (p *flakyPeer) serve(t *testing.T, l net.Listener, script ...step) {
	go func() {
		for n := 0; ; n++ {
			c, err := l.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = c.Close() })
			do := script[min(n, len(script)-1)]
			go func() {
				stream, buf := NewParser().NewSIPStream(), make([]byte, 4096)
				for {
					n, err := c.Read(buf)
					if err != nil {
						return
					}
					_ = stream.ParseSIPStream(buf[:n], func(m Message) {
						if req, ok := m.(*Request); ok {
							p.got <- req.String()
							if !req.IsAck() {
								do(c, req)
							}
						}
					})
				}
			}()
		}
	}()
}

// reset loses the connection the way a restarted host does.
func reset(c net.Conn, _ *Request) {
	_ = c.(*net.TCPConn).SetLinger(0)
	_ = c.Close()
}

func hangUp(c net.Conn, _ *Request) { _ = c.Close() }

func ignore(net.Conn, *Request) {}

func garbage(c net.Conn, _ *Request) {
	_, _ = io.WriteString(c, "SIP/2.0 200 OK\r\nno colon here\r\n\r\n")
}

// answer sends the responses, and then does the rest. Those sent back to back may be
// handled out of order: each has a goroutine of its own.
func answer(rest step, codes ...int) step {
	return func(c net.Conn, req *Request) {
		for i, code := range codes {
			if i > 0 {
				time.Sleep(20 * time.Millisecond)
			}
			_, _ = io.WriteString(c, NewResponseFromRequest(req, code, "answer", nil).String())
		}
		rest(c, req)
	}
}

// next returns the start line of the next request that comes to the peer.
func (p *flakyPeer) next(t *testing.T, within time.Duration) string {
	t.Helper()
	select {
	case m := <-p.got:
		return m
	case <-time.After(within):
		t.Fatal("nothing has come to the peer")
		return ""
	}
}

func (p *flakyPeer) nothing(t *testing.T, during time.Duration) {
	t.Helper()
	select {
	case m := <-p.got:
		line, _, _ := strings.Cut(m, "\r\n")
		t.Fatalf("the peer got one more: %s", line)
	case <-time.After(during):
	}
}

func newPlainTCPClient(t *testing.T, options ...TransactionLayerOption) *TransactionLayer {
	t.Helper()
	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	txl := NewTransactionLayer(tpl, options...)
	t.Cleanup(func() { txl.Close(); _ = tpl.Close() })
	return txl
}

func inDialog(req *Request) *Request {
	req.To().Params = NewParams()
	req.To().Params.Add("tag", "2")
	return req
}

func nextResponse(t *testing.T, tx *ClientTx) int {
	t.Helper()
	select {
	case res := <-tx.Responses():
		return res.StatusCode
	case <-tx.Done():
		t.Fatalf("the transaction is over: %v", tx.Err())
	case <-time.After(5 * time.Second):
		t.Fatal("no response")
	}
	return 0
}

func ended(t *testing.T, tx *ClientTx, want error) {
	t.Helper()
	select {
	case <-tx.Done():
		require.ErrorIs(t, tx.Err(), want)
	case res := <-tx.Responses():
		t.Fatalf("a response: %s", res.StartLine())
	case <-time.After(5 * time.Second):
		t.Fatal("the transaction goes on")
	}
}

// released checks that nothing is left of the connections of a transaction that is
// over: the pool holds those that are alive for the next request, nobody the rest.
func released(t *testing.T, txl *TransactionLayer) {
	t.Helper()
	pool := txl.tpl.tcp.pool
	require.Eventually(t, func() bool {
		pool.mu.RLock()
		defer pool.mu.RUnlock()
		for _, c := range pool.m {
			if c.Ref(0) != 1+TransportIdleConnection {
				return false
			}
		}
		return true
	}, 5*time.Second, 5*time.Millisecond, "a connection is still held")
}

// A request goes by a pooled connection, the write succeeds, and then the peer resets
// it: the peer has restarted, or its address has moved to another host. The request
// used to be lost with a peer that is there — the transaction waited out its Timer B. It
// comes again by a new connection now, the same to a byte: the branch tells a peer that
// did get the first one that this is a retransmission (RFC 3261 17.2.3).
func TestClientTxLostRequestIsRepeated(t *testing.T) {
	for name, c := range map[string]struct {
		method RequestMethod
		lose   step
		codes  []int // responses to the second one
	}{
		"INVITE, reset":              {INVITE, reset, []int{180, 486}},
		"INVITE, closed":             {INVITE, hangUp, []int{486}},
		"INVITE, no message comes":   {INVITE, garbage, []int{486}},
		"BYE, reset":                 {BYE, reset, []int{200}},
		"OPTIONS, reset":             {OPTIONS, reset, []int{404}},
		"UPDATE, reset, slow answer": {UPDATE, reset, []int{100, 200}},
	} {
		t.Run(name, func(t *testing.T) {
			peer := newFlakyPeer(t, c.lose, answer(ignore, c.codes...))
			txl := newPlainTCPClient(t)
			tx, err := txl.NewClientTransaction(context.Background(), tcpRequest(t, c.method, peer.addr))
			require.NoError(t, err)
			defer tx.Terminate()
			first := tx.Connection()
			require.NoError(t, tx.Init())
			for _, code := range c.codes {
				require.Equal(t, code, nextResponse(t, tx))
			}
			require.Equal(t, peer.next(t, 5*time.Second), peer.next(t, 5*time.Second), "the copy is another request")
			if c.method == INVITE {
				require.Contains(t, peer.next(t, 5*time.Second), "ACK ")
			}
			require.True(t, first != tx.Connection())
			tx.Terminate()
			released(t, txl)
			peer.nothing(t, 20*time.Millisecond)
		})
	}
}

// A provisional response does not end the retransmissions of a non-INVITE request over
// UDP (RFC 3261 17.1.2.2), nor does it the repeats here: a proxy that said 100 and
// restarted owes the final one.
func TestClientTxLostAfterTryingIsRepeated(t *testing.T) {
	peer := newFlakyPeer(t, answer(hangUp, 100), answer(ignore, 200))
	tx, err := newPlainTCPClient(t).Request(context.Background(), tcpRequest(t, BYE, peer.addr))
	require.NoError(t, err)
	defer tx.Terminate()
	require.Equal(t, 100, nextResponse(t, tx))
	require.Equal(t, 200, nextResponse(t, tx))
	require.Equal(t, peer.next(t, 5*time.Second), peer.next(t, 5*time.Second))
}

// An answered request is not sent again: over UDP an INVITE is not retransmitted after
// any response, and nothing is after a final one. The peer may come with the rest by a
// connection of its own (RFC 3261 18.2.2).
func TestClientTxAnsweredRequestIsNotRepeated(t *testing.T) {
	for name, c := range map[string]struct {
		method RequestMethod
		code   int
	}{
		"INVITE, 180": {INVITE, 180}, "INVITE, 100": {INVITE, 100}, "INVITE, 200": {INVITE, 200}, "BYE, 200": {BYE, 200},
	} {
		t.Run(name, func(t *testing.T) {
			peer := newFlakyPeer(t, answer(hangUp, c.code), ignore)
			tx, err := newPlainTCPClient(t).Request(context.Background(), tcpRequest(t, c.method, peer.addr))
			require.NoError(t, err)
			defer tx.Terminate()
			require.Equal(t, c.code, nextResponse(t, tx))
			peer.next(t, 5*time.Second)
			peer.nothing(t, 100*time.Millisecond)
			if c.code < 200 {
				select {
				case <-tx.Done():
					t.Fatalf("the transaction is over: %v", tx.Err())
				default:
				}
			}
		})
	}
}

// The peer takes connections and keeps none: a balancer with nobody behind it, a process
// dying of this very message. The request may go elsewhere, and the failure is told —
// after the time a peer has to answer by a connection of its own, not after Timer B.
func TestClientTxLostTwiceFails(t *testing.T) {
	if !ownTimers(t, 100*time.Millisecond, 4*time.Second, 5*time.Second) {
		return
	}
	for _, method := range []RequestMethod{INVITE, OPTIONS} {
		t.Run(string(method), func(t *testing.T) {
			peer := newFlakyPeer(t, reset)
			txl := newPlainTCPClient(t)
			tx, err := txl.Request(context.Background(), tcpRequest(t, method, peer.addr))
			require.NoError(t, err)
			require.Equal(t, peer.next(t, 5*time.Second), peer.next(t, 5*time.Second))
			second := time.Now()
			ended(t, tx, ErrTransactionTransport)
			require.GreaterOrEqual(t, time.Since(second), T1/2, "the peer had no time to answer")
			released(t, txl)
			peer.nothing(t, 2*T1)
		})
	}
}

// The peer that has lost the connection takes no other: nobody is there, and the failure
// is told at once — the call has another route.
func TestClientTxLostRequestPeerIsAway(t *testing.T) {
	peer := newPeerThatLeaves(t)
	txl := newPlainTCPClient(t)
	tx, err := txl.Request(context.Background(), tcpRequest(t, INVITE, peer.addr))
	require.NoError(t, err)
	ended(t, tx, ErrTransactionTransport)
	require.ErrorIs(t, tx.Err(), syscall.ECONNREFUSED)
	released(t, txl)
}

// A request within a dialog has no other place to go, and its failure is the end of a
// live call. It is sent again, whatever happens to its connections, at the pace of
// Timer E, as over UDP: a peer that restarts, or a proxy in front of it, is away for
// seconds.
func TestClientTxWithinDialogOutlivesRestart(t *testing.T) {
	if !ownTimers(t, 30*time.Millisecond, 120*time.Millisecond, 5*time.Second) {
		return
	}
	for _, method := range []RequestMethod{BYE, UPDATE, INVITE} {
		t.Run(string(method), func(t *testing.T) {
			peer := newPeerThatLeaves(t, reset)
			txl := newPlainTCPClient(t)
			start := time.Now()
			tx, err := txl.Request(context.Background(), inDialog(tcpRequest(t, method, peer.addr)))
			require.NoError(t, err)
			defer tx.Terminate()
			was := peer.next(t, 5*time.Second)
			require.Equal(t, was, peer.next(t, 5*time.Second))
			time.Sleep(5 * T1) // refused meanwhile
			peer.nothing(t, 0)
			select {
			case <-tx.Done():
				t.Fatalf("the transaction is over: %v", tx.Err())
			default:
			}

			back, err := net.Listen("tcp", peer.addr)
			require.NoError(t, err)
			defer back.Close()
			peer.serve(t, back, answer(ignore, 200))
			require.Equal(t, was, peer.next(t, T2+time.Second))
			require.Equal(t, 200, nextResponse(t, tx))
			require.Greater(t, time.Since(start), 6*T1, "the requests go one after another without a pause")
			tx.Terminate()
			released(t, txl)
		})
	}
}

// breakingListener resets the connections from..to as it accepts them, and tells of the
// rest in sound, by the address of the peer.
type breakingListener struct {
	net.Listener
	n, from, to int
	sound       sync.Map
}

func (l *breakingListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		n := l.n
		if l.n++; n < l.from || n > l.to {
			l.sound.Store(c.RemoteAddr().String(), true)
			return c, nil
		}
		reset(c, nil)
	}
}

// The host that has taken over accepts a connection and resets it at once, and the repeat
// finds that out before it is written. It is as lost as one written a moment earlier: a
// request within a dialog goes on being repeated, and one outside fails in T1, not at
// once.
func TestClientTxRepeatMeetsBrokenConnection(t *testing.T) {
	if !ownTimers(t, 30*time.Millisecond, 120*time.Millisecond, 5*time.Second) {
		return
	}
	// The first connection is lost with the request or, when known, before it; the next
	// ones are broken before the request is written to them.
	play := func(t *testing.T, method RequestMethod, dialog, known bool, broken int) *ClientTx {
		p, l := listenFlaky(t)
		host := &breakingListener{Listener: l, from: 1, to: broken}
		if known {
			host.from = 0
		}
		p.serve(t, host, reset, answer(ignore, 200))
		txl := newPlainTCPClient(t)
		req := tcpRequest(t, method, p.addr)
		if dialog {
			inDialog(req)
		}
		// a connection may be reset before the dial has returned: that is another story
		settled := func(dial func() error, conn func() Connection) {
			require.Eventually(t, func() bool { return dial() == nil }, 5*time.Second, time.Millisecond)
			c := conn().(*TCPConnection)
			require.Eventually(t, func() bool {
				_, sound := host.sound.Load(c.LocalAddr().String())
				return sound || c.PeerGone()
			}, 5*time.Second, time.Millisecond)
		}
		var tx *ClientTx
		settled(func() (err error) { tx, err = txl.NewClientTransaction(context.Background(), req); return err },
			func() Connection { return tx.Connection() })
		redial := tx.redial
		tx.redial = func() (c Connection, err error) {
			settled(func() error { c, err = redial(); return err }, func() Connection { return c })
			return c, nil
		}
		require.NoError(t, tx.Init())
		return tx
	}

	for _, known := range []bool{false, true} {
		t.Run(fmt.Sprintf("within a dialog, loss known: %v", known), func(t *testing.T) {
			tx := play(t, BYE, true, known, 3)
			select {
			case res := <-tx.Responses():
				require.Equal(t, 200, res.StatusCode)
			case <-tx.Done():
				t.Fatalf("given up: %v", tx.Err())
			}
		})
	}
	t.Run("outside", func(t *testing.T) {
		tx := play(t, OPTIONS, false, false, 100)
		began := time.Now()
		select {
		case <-tx.Done():
			require.ErrorIs(t, tx.Err(), ErrTransactionTransport)
			require.GreaterOrEqual(t, time.Since(began), T1/2)
		case <-time.After(5 * time.Second):
			t.Fatal("no failure reported")
		}
	})
}

// It goes on for as long as the transaction does: Timer F ends it.
func TestClientTxWithinDialogTimesOut(t *testing.T) {
	if !ownTimers(t, 5*time.Millisecond, 40*time.Millisecond, 5*time.Second) {
		return
	}
	peer := newFlakyPeer(t, reset)
	txl := newPlainTCPClient(t)
	tx, err := txl.Request(context.Background(), inDialog(tcpRequest(t, BYE, peer.addr)))
	require.NoError(t, err)
	ended(t, tx, ErrTransactionTimeout)
	copies := len(peer.got)
	require.Greater(t, copies, 5)
	require.Less(t, copies, 14, "Timer E of 5, 10, 20 and 40 ms makes a dozen in 64*T1")
	released(t, txl)
}

// The transport is closing: there will be no connection, and the transaction does not wait
// for one until its Timer F.
func TestClientTxWithinDialogTransportCloses(t *testing.T) {
	if !ownTimers(t, 50*time.Millisecond, 50*time.Millisecond, 5*time.Second) {
		return
	}
	peer := newPeerThatLeaves(t)
	txl := newPlainTCPClient(t)
	tx, err := txl.Request(context.Background(), inDialog(tcpRequest(t, BYE, peer.addr)))
	require.NoError(t, err)
	peer.next(t, 5*time.Second)
	require.Eventually(t, func() bool { return txl.tpl.tcp.pool.Size() == 0 }, 5*time.Second, time.Millisecond)
	start := time.Now()
	require.NoError(t, txl.tpl.Close())
	ended(t, tx, ErrTransactionTransport)
	require.ErrorIs(t, tx.Err(), ErrTransportClosed)
	require.Less(t, time.Since(start), 32*T1)
}

// A connection lives for days, and a transaction for seconds: it leaves nothing behind.
func TestClientTxLeavesNothingAtConnection(t *testing.T) {
	peer := newFlakyPeer(t, answer(ignore, 200))
	txl := newPlainTCPClient(t)
	over := func() weak.Pointer[ClientTx] {
		tx, err := txl.Request(context.Background(), tcpRequest(t, BYE, peer.addr))
		require.NoError(t, err)
		require.Equal(t, 200, nextResponse(t, tx))
		tx.Terminate()
		return weak.Make(tx)
	}()
	require.Eventually(t, func() bool { runtime.GC(); return over.Value() == nil }, 5*time.Second, 10*time.Millisecond,
		"the connection still holds the transaction")
	require.NotNil(t, txl.tpl.tcp.pool.getUnref(peer.addr))
}

// Nobody waits for the answer any more, or the connection was closed on this side — the
// transport shuts down, the address has moved to another node (DropStreams): the request
// is not sent again.
func TestClientTxLostRequestIsLeft(t *testing.T) {
	for _, tag := range []bool{false, true} {
		request := func(peer *flakyPeer) *Request {
			req := tcpRequest(t, BYE, peer.addr)
			if tag {
				inDialog(req)
			}
			return req
		}
		name := map[bool]string{true: "within a dialog", false: "outside"}[tag]
		t.Run(name+", closed here", func(t *testing.T) {
			for _, end := range []func(*TransactionLayer){
				func(txl *TransactionLayer) { txl.tpl.DropStreams() },
				func(txl *TransactionLayer) { _ = txl.tpl.Close() },
			} {
				peer := newFlakyPeer(t, ignore)
				txl := newPlainTCPClient(t)
				tx, err := txl.Request(context.Background(), request(peer))
				require.NoError(t, err)
				peer.next(t, 5*time.Second)
				end(txl)
				peer.nothing(t, 50*time.Millisecond)
				tx.Terminate()
			}
		})
		t.Run(name+", the sender has left", func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			peer := newFlakyPeer(t, func(c net.Conn, req *Request) { cancel(); reset(c, req) })
			tx, err := newPlainTCPClient(t).Request(ctx, request(peer))
			require.NoError(t, err)
			defer tx.Terminate()
			peer.next(t, 5*time.Second)
			peer.nothing(t, 50*time.Millisecond)
		})
		t.Run(name+", the transaction is over", func(t *testing.T) {
			var tx *ClientTx
			var ready sync.WaitGroup
			ready.Add(1)
			peer := newFlakyPeer(t, func(c net.Conn, req *Request) { ready.Wait(); tx.Terminate(); reset(c, req) })
			txl := newPlainTCPClient(t)
			tx, err := txl.Request(context.Background(), request(peer))
			require.NoError(t, err)
			ready.Done()
			peer.next(t, 5*time.Second)
			peer.nothing(t, 50*time.Millisecond)
			released(t, txl)
		})
		t.Run(name+", the layer ends transactions itself", func(t *testing.T) {
			peer := newFlakyPeer(t, reset)
			tx, err := newPlainTCPClient(t, WithTransactionLayerTerminateOnConnClose()).Request(context.Background(), request(peer))
			require.NoError(t, err)
			require.Nil(t, tx.unwatch)
			ended(t, tx, ErrTransactionTransport)
			peer.next(t, 5*time.Second)
			peer.nothing(t, 50*time.Millisecond)
		})
	}
}

// The response comes while the new connection is being opened — by one the peer has
// opened itself: the request stays where it is, whether the state machine has seen the
// response by then or not.
func TestClientTxAnsweredWhileReconnecting(t *testing.T) {
	peer := newFlakyPeer(t, reset, ignore)
	txl := newPlainTCPClient(t)
	req := tcpRequest(t, INVITE, peer.addr)
	tx, err := txl.NewClientTransaction(context.Background(), req)
	require.NoError(t, err)
	defer tx.Terminate()
	dial, connected := tx.redial, make(chan struct{})
	tx.redial = func() (Connection, error) {
		defer close(connected)
		c, err := dial()
		txl.handleMessage(NewResponseFromRequest(req, 180, "Ringing", nil))
		return c, err
	}
	require.NoError(t, tx.Init())
	peer.next(t, 5*time.Second)
	<-connected
	peer.nothing(t, 50*time.Millisecond)
	require.Equal(t, 180, nextResponse(t, tx))
	peer.nothing(t, 20*time.Millisecond)
	tx.Terminate()
	released(t, txl)
}

// The 100 a server sends on its own does not depend on a copy of the request coming
// first: one lost with its connection is repeated within milliseconds, long before the
// 200 ms are over (RFC 3261 17.2.1).
func TestServerTxTryingAfterEarlyRetransmission(t *testing.T) {
	req := testCreateRequest(t, "INVITE", "sip:b@127.0.0.99:5060", "TCP", "127.0.0.2:5060")
	conn := &notedConn{sent: make(chan Message, 1)}
	tx := NewServerTx("early copy", req, conn, DefaultLogger())
	require.NoError(t, tx.Init())
	defer tx.Terminate()
	require.NoError(t, tx.Receive(req))
	select {
	case res := <-conn.sent:
		require.Equal(t, 100, res.(*Response).StatusCode)
	case <-time.After(5 * time.Second):
		t.Fatal("no 100 Trying")
	}
}

// notedConn passes on what is written to it.
type notedConn struct {
	stubConn
	sent chan Message
}

func (c *notedConn) WriteMsg(msg Message) error { c.sent <- msg; return nil }
