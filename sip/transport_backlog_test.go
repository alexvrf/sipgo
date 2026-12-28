package sip

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// aRead is how many of the messages sent here one read may bring at most; the reading
// stops between reads, so a backlog may be that much over the limit.
var aRead = int(TransportBufferReadSize) / 200

// silentPeer sends and does not read until told to.
type silentPeer struct {
	conn net.Conn
	sent int
}

func options(from net.Conn, n int) string {
	return fmt.Sprintf("OPTIONS sip:b@127.0.0.1 SIP/2.0\r\nVia: SIP/2.0/TCP %s;branch=z9hG4bK-%d\r\nMax-Forwards: 70\r\n"+
		"From: <sip:a@127.0.0.1>;tag=1\r\nTo: <sip:b@127.0.0.1>\r\nCall-ID: silent-%d\r\nCSeq: 1 OPTIONS\r\nContent-Length: 0\r\n\r\n",
		from.LocalAddr(), n, n)
}

// smallBuffers is a Control that sets the buffers of a socket to size before it is
// connected, and its segments to what goes over Ethernet. Buffers narrowed later, or no
// larger than a segment of the loopback, 64 KB, stall TCP itself now and then: the window
// stays closed though all is read, and moves only by probes, one in 200 ms.
func smallBuffers(size int) func(string, string, syscall.RawConn) error {
	return func(_, _ string, c syscall.RawConn) (err error) {
		return errors.Join(c.Control(func(fd uintptr) {
			err = errors.Join(syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, size),
				syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF, size),
				syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_MAXSEG, 1448))
		}), err)
	}
}

func dialSmall(t *testing.T, addr string) *net.TCPConn {
	t.Helper()
	c, err := (&net.Dialer{Control: smallBuffers(64 << 10)}).Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c.(*net.TCPConn)
}

// flood sends requests until one cannot be written for a while; it returns the most
// goroutines seen on the way.
func (p *silentPeer) flood(t *testing.T) (peak int) {
	t.Helper()
	for p.sent < 200_000 {
		msg := options(p.conn, p.sent)
		require.NoError(t, p.conn.SetWriteDeadline(time.Now().Add(time.Second)))
		n, err := io.WriteString(p.conn, msg)
		if n := runtime.NumGoroutine(); n > peak {
			// the count runs ahead for a moment by the goroutines a processor keeps
			// ready, up to 32 of them: what is there to stay is there a little later too
			time.Sleep(time.Millisecond)
			peak = max(peak, min(n, runtime.NumGoroutine()))
		}
		if err != nil {
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.NoError(t, p.conn.SetWriteDeadline(time.Time{}))
			go func() { _, _ = io.WriteString(p.conn, msg[n:]) }() // the rest of this one
			p.sent++
			return peak
		}
		p.sent++
	}
	t.Fatalf("%d requests taken from a peer that reads no answers", p.sent)
	return peak
}

// answers counts the responses that have come by the connection until all have.
func (p *silentPeer) answers(t *testing.T) int {
	t.Helper()
	got := 0
	stream, buf := NewParser().NewSIPStream(), make([]byte, 64<<10)
	require.NoError(t, p.conn.SetReadDeadline(time.Now().Add(30*time.Second)))
	for got < p.sent {
		n, err := p.conn.Read(buf)
		if err != nil {
			t.Logf("reading: %v", err)
			return got
		}
		if err := stream.ParseSIPStream(buf[:n], func(Message) { got++ }); err != nil && !errors.Is(err, ErrParseSipPartial) {
			t.Fatal(err)
		}
	}
	return got
}

// A peer that sends requests and does not read the answers is not read either: what it
// makes the node keep is bounded, and a peer that has only been slow gets every answer.
// Before, each request took a goroutine, as fast as they came.
func TestSilentReaderIsNotRead(t *testing.T) {
	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	txl := NewTransactionLayer(tpl)
	txl.OnRequest(func(req *Request, tx *ServerTx) { _ = tx.Respond(NewResponseFromRequest(req, 200, "OK", nil)) })
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = tpl.ServeTCP(l) }()
	t.Cleanup(func() { txl.Close(); _ = tpl.Close() })

	peer := &silentPeer{conn: dialSmall(t, l.Addr().String())}
	before := runtime.NumGoroutine()
	// The connection, its reader and the backlog. Not 2: a request is not counted between
	// its transaction and the write of its answer, and what is owed is forgiven whenever no
	// more than maxBacklog is left, so a slow machine keeps several rounds alive. Under the
	// race detector, with three such processes on four cores, up to 650 requests were.
	// Without the bound it is all of them.
	require.LessOrEqual(t, peer.flood(t)-before, 2+10*(maxBacklog+aRead))
	require.Equal(t, peer.sent, peer.answers(t), "answers lost")
}

// Much to say at once does not stop the reading: the answers to requests the UA has held
// go by the thousand, and a peer that writes something for each as it reads, with one
// thread for both, would wait for the side that waits for it.
func TestMuchToReadDoesNotStopTheReading(t *testing.T) {
	for _, tt := range []struct {
		name  string
		held  int
		every int // a new request for so many messages read
	}{
		{"requests held", 1500, 0},
		{"requests held, with new ones", 1500, 2},
		{"requests held, a new one for each", 1500, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
			txl := NewTransactionLayer(tpl)
			held := make(chan struct{})
			serve := sync.OnceFunc(func() { close(held) })
			var heard sync.Map // Method: *atomic.Int32
			count := func(m RequestMethod) *atomic.Int32 {
				n, _ := heard.LoadOrStore(m, new(atomic.Int32))
				return n.(*atomic.Int32)
			}
			txl.OnRequest(func(req *Request, tx *ServerTx) {
				count(req.Method).Add(1)
				switch req.Method {
				case INFO:
					<-held
					_ = tx.Respond(NewResponseFromRequest(req, 200, "OK", make([]byte, 650)))
				case OPTIONS:
					_ = tx.Respond(NewResponseFromRequest(req, 200, "OK", nil))
				}
			})
			l, err := (&net.ListenConfig{Control: smallBuffers(32 << 10)}).Listen(context.Background(), "tcp", "127.0.0.1:0")
			require.NoError(t, err)
			go func() { _ = tpl.ServeTCP(l) }()
			t.Cleanup(func() { serve(); txl.Close(); _ = tpl.Close() })
			raw := dialSmall(t, l.Addr().String())
			require.NoError(t, raw.SetDeadline(time.Now().Add(20*time.Second))) // a node that does not read fails the check
			send := func(method RequestMethod, n int) {
				_, _ = fmt.Fprintf(raw, "%s sip:b@127.0.0.1 SIP/2.0\r\nVia: SIP/2.0/TCP %s;branch=z9hG4bK-%d\r\nMax-Forwards: 70\r\n"+
					"From: <sip:a@127.0.0.1>;tag=1\r\nTo: <sip:b@127.0.0.1>\r\nCall-ID: much-%d\r\nCSeq: 1 %s\r\nSubject: %s\r\nContent-Length: 0\r\n\r\n",
					method, raw.LocalAddr(), n, n, method, strings.Repeat("x", 300))
			}
			all := func(what string, m RequestMethod, n int) {
				t.Helper()
				require.Eventually(t, func() bool { return int(count(m).Load()) == n }, 5*time.Second, time.Millisecond, what)
			}

			for n := range tt.held {
				send(INFO, n)
			}
			all("not read while the UA is busy", INFO, tt.held)

			var got atomic.Int32
			go func() {
				stream, buf := NewParser().NewSIPStream(), make([]byte, 4096)
				for {
					n, err := raw.Read(buf)
					if err != nil {
						return
					}
					_ = stream.ParseSIPStream(buf[:n], func(m Message) {
						if m.CSeq() != nil && m.CSeq().MethodName == OPTIONS {
							return
						}
						k := int(got.Add(1))
						send(ACK, 2_000_000+k)
						if tt.every > 0 && k%tt.every == 0 {
							send(OPTIONS, 3_000_000+k)
						}
					})
				}
			}()

			serve()
			require.Eventually(t, func() bool { return int(got.Load()) == tt.held }, 15*time.Second, time.Millisecond,
				"the two sides wait for each other")
			if tt.every > 0 {
				all("new requests", OPTIONS, tt.held/tt.every)
			}
		})
	}
}

// Repeats of a 2xx pile up neither in a transaction that is stuck on the ACK nor, once it
// is gone, in the handler of responses without one. The peer in question repeats them
// and does not read.
func TestRepeated2xxDoNotPileUp(t *testing.T) {
	const repeats = 3000
	stuck := make(chan struct{})
	free := sync.OnceFunc(func() { close(stuck) })
	t.Cleanup(free)
	var strays atomic.Int32
	txl := newPlainTCPClient(t, WithTransactionLayerUnhandledResponseHandler(func(*Response) { strays.Add(1); <-stuck }))
	flood := make(chan struct{})
	peer := newFlakyPeer(t, func(c net.Conn, req *Request) {
		ok := NewResponseFromRequest(req, 200, "OK", nil).String()
		_, _ = io.WriteString(c, ok)
		go func() {
			for range flood {
				_, _ = io.WriteString(c, strings.Repeat(ok, repeats))
			}
		}()
	})
	req := tcpRequest(t, INVITE, peer.addr)
	tx, err := txl.Request(context.Background(), req)
	require.NoError(t, err)
	tx.OnRetransmission(func(*Response) { <-stuck })
	require.Equal(t, 200, (<-tx.Responses()).StatusCode)

	before := runtime.NumGoroutine()
	settled := func() (n int) {
		for last := -1; n != last; time.Sleep(200 * time.Millisecond) {
			last, n = n, runtime.NumGoroutine()
		}
		return n
	}
	flood <- struct{}{}
	require.LessOrEqual(t, settled()-before, maxBacklog, "in the transaction")

	txl.clientTransactions.drop(tx.key)
	flood <- struct{}{}
	require.LessOrEqual(t, settled()-before, 2*maxBacklog+aRead, "without one")
	require.NotZero(t, strays.Load(), "the check checks nothing")
	free()
	require.Eventually(t, func() bool { return strays.Load() == repeats }, 10*time.Second, time.Millisecond,
		"the reading has not gone on")
}

// However many provisional responses wait for a TU that is busy, the final one gets in
// line: over TCP it will not come again.
func TestFinalResponseIsAlwaysAdmitted(t *testing.T) {
	txl := newPlainTCPClient(t)
	peer := newFlakyPeer(t, func(c net.Conn, req *Request) {
		_, _ = io.WriteString(c, strings.Repeat(NewResponseFromRequest(req, 183, "Session Progress", nil).String(), 5*maxBacklog)+
			NewResponseFromRequest(req, 486, "Busy Here", nil).String())
	})
	tx, err := txl.Request(context.Background(), tcpRequest(t, INVITE, peer.addr))
	require.NoError(t, err)
	require.Eventually(t, func() bool { tx.mu.Lock(); defer tx.mu.Unlock(); return tx.final }, 5*time.Second, time.Millisecond)
	got := 0
	for deadline := time.After(5 * time.Second); ; got++ {
		select {
		case res := <-tx.Responses():
			if res.StatusCode == 486 {
				require.LessOrEqual(t, got, maxBacklog+1)
				return
			}
		case <-deadline:
			t.Fatalf("no final response after %d provisional", got)
		}
	}
}
