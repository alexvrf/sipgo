package sip

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http/httptest"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/stretchr/testify/require"
)

// opening is a caller that waits for a connection.
type opening struct {
	conn Connection
	err  error
	done chan struct{}
}

// ask starts open and returns once its caller waits for the dial of g.
func ask(t *testing.T, g *dialGroup, open func() (Connection, error)) *opening {
	t.Helper()
	waiting := func() (n int) {
		g.mu.Lock()
		defer g.mu.Unlock()
		for _, d := range g.m { // every test here dials one address
			n += d.waiting
		}
		return n
	}
	before, o := waiting(), &opening{done: make(chan struct{})}
	go func() {
		o.conn, o.err = open()
		close(o.done)
	}()
	require.Eventually(t, func() bool { return waiting() == before+1 }, 5*time.Second, time.Millisecond)
	return o
}

func (o *opening) result(t *testing.T) (Connection, error) {
	t.Helper()
	select {
	case <-o.done:
		return o.conn, o.err
	case <-time.After(5 * time.Second):
		t.Fatal("a caller is still waiting")
		return nil, nil
	}
}

func (o *opening) fails(t *testing.T, want error) {
	t.Helper()
	c, err := o.result(t)
	require.ErrorIs(t, err, want)
	require.Nil(t, c)
}

// One dial for all, and it does not end with those whose time is over: the others
// have theirs.
func TestDialGroupOutlivesTheFirst(t *testing.T) {
	g, opened, want, dials := &dialGroup{}, make(chan struct{}), &UDPConnection{}, 0
	do := func(ctx context.Context) func() (Connection, error) {
		return func() (Connection, error) {
			return g.do(ctx, "peer", func(ctx context.Context) (Connection, error) {
				dials++
				select {
				case <-opened:
					return want, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			})
		}
	}
	first, hangUp := context.WithCancel(context.Background())
	short, over := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer over()
	a, b, c := ask(t, g, do(first)), ask(t, g, do(short)), ask(t, g, do(context.Background()))
	hangUp()
	a.fails(t, context.Canceled)
	b.fails(t, context.DeadlineExceeded)
	close(opened)
	got, err := c.result(t)
	require.NoError(t, err)
	require.Same(t, want, got)
	require.Equal(t, 1, dials)
	require.Empty(t, g.m)
}

// With nobody left to wait for it the dial is given up, and the next one starts
// anew — even if the old one is yet to return, and whatever it returns then.
func TestDialGroupGivenUpByTheLast(t *testing.T) {
	g := &dialGroup{}
	givenUp, returned := make(chan struct{}), make(chan struct{})
	old := func(ctx context.Context) func() (Connection, error) {
		return func() (Connection, error) {
			return g.do(ctx, "peer", func(ctx context.Context) (Connection, error) {
				<-ctx.Done()
				close(givenUp)
				<-returned
				return nil, errors.New("of the old dial")
			})
		}
	}
	one, stopOne := context.WithCancel(context.Background())
	two, stopTwo := context.WithCancel(context.Background())
	defer stopTwo()
	a, b := ask(t, g, old(one)), ask(t, g, old(two))
	stopOne()
	a.fails(t, context.Canceled)
	select {
	case <-givenUp:
		t.Fatal("the dial was given up while a caller still waits")
	case <-time.After(20 * time.Millisecond):
	}
	stopTwo()
	b.fails(t, context.Canceled)
	select {
	case <-givenUp:
	case <-time.After(5 * time.Second):
		t.Fatal("the dial goes on with nobody waiting for it")
	}

	opened, want := make(chan struct{}), &UDPConnection{}
	c := ask(t, g, func() (Connection, error) {
		return g.do(context.Background(), "peer", func(context.Context) (Connection, error) { <-opened; return want, nil })
	})
	close(returned)
	time.Sleep(20 * time.Millisecond) // the old dial is over
	g.mu.Lock()
	n := len(g.m)
	g.mu.Unlock()
	require.Equal(t, 1, n, "the old dial took the new one with it")
	close(opened)
	got, err := c.result(t)
	require.NoError(t, err)
	require.Same(t, want, got)

	_, err = g.do(one, "peer", func(context.Context) (Connection, error) {
		t.Error("a connection is opened for a caller that has already left")
		return nil, nil
	})
	require.ErrorIs(t, err, context.Canceled)
}

// slowPeer accepts connections and lets them open when told to.
type slowPeer struct {
	addr   Addr
	asked  chan net.Conn // a connection is being opened; nil if there is none yet
	open   chan struct{} // closed: let them open
	opened chan net.Conn
	gaveUp chan struct{} // the other side does not dial any more (TCP)
}

// newSlowPeer returns a peer and the transport layer of a node that goes to it.
func newSlowPeer(t *testing.T, network string) (*slowPeer, *TransportLayer) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = l.Close() })
	a := l.Addr().(*net.TCPAddr)
	p := &slowPeer{addr: Addr{IP: a.IP, Port: a.Port}, asked: make(chan net.Conn, 4), open: make(chan struct{}),
		opened: make(chan net.Conn, 4), gaveUp: make(chan struct{}, 4)}
	srv := httptest.NewUnstartedServer(nil) // for its certificate
	srv.StartTLS()
	certs := srv.TLS.Certificates
	srv.Close()

	var transports TransportsConfig
	if network == "tcp" { // it has no handshake to be slow with: the SYN waits
		transports.TCP = &TransportTCP{DialerCreate: func(laddr net.Addr) net.Dialer {
			return net.Dialer{LocalAddr: laddr, ControlContext: func(ctx context.Context, _, _ string, _ syscall.RawConn) error {
				p.asked <- nil
				select {
				case <-p.open:
					return nil
				case <-ctx.Done():
					p.gaveUp <- struct{}{}
					return ctx.Err()
				}
			}}
		}}
	}
	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), &tls.Config{InsecureSkipVerify: true}, WithTransportLayerTransports(transports))
	t.Cleanup(func() { _ = tpl.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = c.Close() })
			go p.serve(c, network, certs)
		}
	}()
	return p, tpl
}

func (p *slowPeer) serve(c net.Conn, network string, certs []tls.Certificate) {
	if network != "tcp" {
		p.asked <- c
		<-p.open
	}
	secure := network == "tls" || network == "wss"
	if secure {
		c = tls.Server(c, &tls.Config{Certificates: certs})
	}
	var err error
	if network == "ws" || network == "wss" {
		_, err = ws.Upgrade(c)
	} else if secure {
		err = c.(*tls.Conn).Handshake()
	}
	if err == nil {
		p.opened <- c
	}
}

func (p *slowPeer) send(t *testing.T, c net.Conn, network, text string) {
	t.Helper()
	var err error
	if network == "ws" || network == "wss" {
		err = wsutil.WriteServerText(c, []byte(text))
	} else {
		_, err = c.Write([]byte(text))
	}
	require.NoError(t, err)
}

func received[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal(what)
		panic("unreachable")
	}
}

func streamsOf(tpl *TransportLayer, network string) *ConnectionPool {
	switch network {
	case "tcp":
		return tpl.tcp.pool
	case "tls":
		return tpl.tls.pool
	case "ws":
		return tpl.ws.pool
	default:
		return tpl.wss.pool
	}
}

// A caller hangs up while the connection to the peer is being opened, and the next
// call goes by that connection. It failed with "operation was canceled" before:
// all who wait for one address share a dial, and it ran by the context of the first.
//
// The connection is whole although the one who has asked for it is gone: messages
// that come by it are read, and there is a reference for everyone who holds it.
func TestSharedDialOutlivesTheFirstCall(t *testing.T) {
	for _, network := range []string{"tcp", "tls", "ws", "wss"} {
		t.Run(network, func(t *testing.T) {
			peer, tpl := newSlowPeer(t, network)
			came := make(chan Message, 4)
			call := func(ctx context.Context) func() (Connection, error) {
				return func() (Connection, error) {
					return tpl.getTransport(network).CreateConnection(ctx, Addr{}, peer.addr, func(m Message) { came <- m })
				}
			}
			ctx, hangUp := context.WithCancel(context.Background())
			first := ask(t, &streamsOf(tpl, network).sf, call(ctx))
			received(t, peer.asked, "no connection is being opened")
			second := ask(t, &streamsOf(tpl, network).sf, call(context.Background()))
			hangUp()
			first.fails(t, context.Canceled)
			close(peer.open)
			c, err := second.result(t)
			require.NoError(t, err)
			require.Equal(t, 1+TransportIdleConnection+1, c.Ref(0), "the reader, the pool and the call")

			peer.send(t, received(t, peer.opened, "the connection is not open"), network, "OPTIONS sip:a@127.0.0.1 SIP/2.0\r\n"+
				"Via: SIP/2.0/TCP 127.0.0.1;branch=z9hG4bK1\r\nCSeq: 1 OPTIONS\r\nCall-ID: 1\r\nContent-Length: 0\r\n\r\n")
			require.Equal(t, "OPTIONS", string(received(t, came, "nobody reads the connection").(*Request).Method))
			require.Empty(t, peer.asked, "there was another dial")
		})
	}
}

// Nobody waits any more: the opening is given up, and not only by the callers. The
// peer sees it too, one that has never answered the handshake included.
func TestSharedDialGivenUpByTheLastCall(t *testing.T) {
	for _, network := range []string{"tcp", "tls", "ws", "wss"} {
		t.Run(network, func(t *testing.T) {
			peer, tpl := newSlowPeer(t, network)
			ctx, hangUp := context.WithCancel(context.Background())
			call := func() (Connection, error) {
				return tpl.getTransport(network).CreateConnection(ctx, Addr{}, peer.addr, func(Message) {})
			}
			first := ask(t, &streamsOf(tpl, network).sf, call)
			c := received(t, peer.asked, "no connection is being opened")
			second := ask(t, &streamsOf(tpl, network).sf, call)
			hangUp()
			first.fails(t, context.Canceled)
			second.fails(t, context.Canceled)
			if network == "tcp" {
				received(t, peer.gaveUp, "the connection is still being opened")
				return
			}
			require.NoError(t, c.SetReadDeadline(time.Now().Add(5*time.Second)))
			_, err := io.Copy(io.Discard, c) // the beginning of the handshake, and the end
			require.NotErrorIs(t, err, os.ErrDeadlineExceeded, "the connection is still being opened")
		})
	}
}

// The transport shuts down: nobody gets the connection that is being opened, nor
// does the pool.
func TestSharedDialEndsWithTheTransport(t *testing.T) {
	peer, tpl := newSlowPeer(t, "tcp")
	o := ask(t, &tpl.tcp.pool.sf, func() (Connection, error) {
		return tpl.tcp.CreateConnection(context.Background(), Addr{}, peer.addr, func(Message) {})
	})
	received(t, peer.asked, "no connection is being opened")
	_ = tpl.Close()
	o.fails(t, ErrTransportClosed)
	require.Zero(t, tpl.tcp.pool.Size())

	// It opened at the very moment, before it could learn
	pool, conn := newConnectionPool(), &stubConn{}
	o = ask(t, &pool.sf, func() (Connection, error) {
		return pool.addSingleflight(context.Background(), peer.addr, Addr{}, true, false, func(ctx context.Context) (Connection, error) {
			<-ctx.Done()
			return conn, nil
		})
	})
	_ = pool.Clear()
	o.fails(t, ErrTransportClosed)
	require.Zero(t, pool.Size())
	require.EqualValues(t, 1, conn.closes.Load(), "the connection is left open")
}
