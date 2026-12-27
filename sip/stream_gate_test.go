package sip

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A gate keeps the messages of a node that does not know whether its calls are
// still its own. What it lets go is written; what it does not is dropped, and the
// writer hears of no failure, as with a lost datagram: there is no peer to blame.
// It stands before connections opened and accepted alike. The answer to a
// keep-alive is no message, and does not wait (RFC 5626 3.5.1).
func TestStreamGate(t *testing.T) {
	for _, accepted := range []bool{false, true} {
		t.Run(fmt.Sprintf("accepted: %v", accepted), func(t *testing.T) {
			asked, verdict := make(chan struct{}, 1), make(chan bool)
			gate := func() bool { asked <- struct{}{}; return <-verdict }
			tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil,
				WithTransportLayerTransports(TransportsConfig{TCP: &TransportTCP{Gate: gate}}))
			t.Cleanup(func() { _ = tpl.Close() })
			l, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			t.Cleanup(func() { _ = l.Close() })
			at := l.Addr().(*net.TCPAddr)

			var conn Connection
			var side net.Conn
			if accepted {
				go func() { _ = tpl.ServeTCP(l) }()
				side, err = net.Dial("tcp", at.String())
				require.NoError(t, err)
				require.Eventually(t, func() bool {
					conn = tpl.tcp.pool.Get(side.LocalAddr().String())
					return conn != nil
				}, 5*time.Second, time.Millisecond)
			} else {
				conn, err = tpl.tcp.CreateConnection(context.Background(), Addr{}, Addr{IP: at.IP, Port: at.Port}, func(Message) {})
				require.NoError(t, err)
				side, err = l.Accept()
				require.NoError(t, err)
			}
			t.Cleanup(func() { _ = side.Close() })

			lines := make(chan string, 64)
			go func() {
				for s := bufio.NewScanner(side); s.Scan(); {
					lines <- s.Text()
				}
			}()
			line := func(what string) string {
				select {
				case l := <-lines:
					return l
				case <-time.After(5 * time.Second):
					t.Fatal(what)
					return ""
				}
			}
			write := func(method RequestMethod) <-chan error {
				req, done := testCreateRequest(t, string(method), "sip:b@127.0.0.1", "TCP", "127.0.0.1:5060"), make(chan error, 1)
				go func() { done <- conn.WriteMsg(req) }()
				select {
				case <-asked:
				case <-time.After(5 * time.Second):
					t.Fatal("the gate was not asked")
				}
				return done
			}
			quiet := func(what string) {
				select {
				case l := <-lines:
					t.Fatalf("%s: %q has come", what, l)
				case <-time.After(50 * time.Millisecond):
				}
			}
			ping := func() {
				_, err := side.Write([]byte("\r\n\r\n"))
				require.NoError(t, err)
				require.Empty(t, line("no answer to a keep-alive"))
			}

			kept := write(OPTIONS)
			quiet("the gate is down")
			ping()
			verdict <- true
			require.NoError(t, <-kept)
			require.Contains(t, line("the message has not come"), "OPTIONS ")
			for line("the message has not come whole") != "" {
			}

			dropped := write(BYE)
			verdict <- false
			require.NoError(t, <-dropped)
			ping() // and nothing before its answer
			quiet("the message is dropped")
		})
	}
}
