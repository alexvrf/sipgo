package sip

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// refuseStateless refuses a request the way a UAS without state does.
func refuseStateless(req *Request) (*Response, bool) {
	if req.IsAck() || req.IsCancel() {
		return nil, true
	}
	return NewStatelessResponse(req, StatusForbidden, "Forbidden"), true
}

// statelessPeer talks to a transaction layer over UDP from one socket and
// names another in Via.
type statelessPeer struct {
	t            *testing.T
	txl          *TransactionLayer
	node         net.Addr
	from, sentBy *net.UDPConn
}

func newStatelessPeer(t *testing.T, passed chan *Request) *statelessPeer {
	t.Helper()
	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	txl := NewTransactionLayer(tpl,
		WithTransactionLayerStatelessHandler(func(req *Request) (*Response, bool) {
			if req.Method == INFO {
				return nil, false // not one to refuse
			}
			return refuseStateless(req)
		}))
	txl.OnRequest(func(req *Request, tx *ServerTx) { passed <- req })
	socket := func() *net.UDPConn {
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		require.NoError(t, err)
		return c
	}
	node, p := socket(), &statelessPeer{t: t, txl: txl, from: socket(), sentBy: socket()}
	p.node = node.LocalAddr()
	served := make(chan struct{})
	go func() { defer close(served); _ = tpl.ServeUDP(node) }()
	t.Cleanup(func() {
		_ = node.Close()
		<-served
		txl.Close()
		_ = tpl.Close()
		_, _ = p.from.Close(), p.sentBy.Close()
	})
	return p
}

func (p *statelessPeer) send(method RequestMethod, callID, via string) {
	p.t.Helper()
	_, err := p.from.WriteTo([]byte(statelessRequest(method, "UDP", p.sentBy.LocalAddr().String(), callID, via)), p.node)
	require.NoError(p.t, err)
}

func statelessRequest(method RequestMethod, transport, sentBy, callID, via string) string {
	return fmt.Sprintf("%s sip:b@127.0.0.1 SIP/2.0\r\nVia: SIP/2.0/%s %s;branch=z9hG4bK%s%s\r\n"+
		"From: <sip:a@127.0.0.1>;tag=1\r\nTo: <sip:b@127.0.0.1>\r\nCall-ID: %s\r\nCSeq: 1 %s\r\nContent-Length: 0\r\n\r\n",
		method, transport, sentBy, callID, via, callID, method)
}

// answer reads the next response off c; nil when none comes within wait.
func (p *statelessPeer) answer(c *net.UDPConn, wait time.Duration) *Response {
	p.t.Helper()
	buf := make([]byte, 4096)
	require.NoError(p.t, c.SetReadDeadline(time.Now().Add(wait)))
	n, _, err := c.ReadFrom(buf)
	if err != nil {
		return nil
	}
	msg, err := NewParser().ParseSIP(buf[:n])
	require.NoError(p.t, err)
	return msg.(*Response)
}

func (p *statelessPeer) transactions() int {
	p.txl.serverTransactions.mu.RLock()
	defer p.txl.serverTransactions.mu.RUnlock()
	return len(p.txl.serverTransactions.items)
}

// A request refused without state leaves no transaction behind, and every
// copy of it gets one response with one and the same To tag (RFC 3261 8.2.7:
// "To header tags MUST be generated for responses in a stateless manner - in a
// manner that will generate the same tag for the same request consistently").
// Forgetting the transaction alone would not do: NewResponseFromRequest makes
// up a new tag for each response.
func TestStatelessRefusalKeepsNothing(t *testing.T) {
	p := newStatelessPeer(t, make(chan *Request, 1))
	tags := map[string]bool{}
	for _, method := range []RequestMethod{INVITE, OPTIONS, REGISTER, SUBSCRIBE} {
		id := strings.ToLower(string(method))
		var tag string
		for i := range 2 {
			p.send(method, id, "")
			res := p.answer(p.sentBy, 2*time.Second)
			require.NotNil(t, res, "%s, copy %d: no response at the address of Via (RFC 3261 18.2.2)", method, i+1)
			require.Equal(t, StatusForbidden, res.StatusCode)
			got, _ := res.To().Params.Get("tag")
			require.NotEmpty(t, got)
			if i == 0 {
				tag = got
				require.False(t, tags[tag], "%s has the To tag of another request", method)
				tags[tag] = true
			}
			require.Equal(t, tag, got, "%s: the retransmission is refused by another UAS", method)
		}
	}
	require.Zero(t, p.transactions(), "refused requests keep server transactions")
}

// A stateless UAS "MUST ignore ACK requests" and "CANCEL requests" (RFC 3261
// 8.2.7), and what the handler leaves alone goes the usual way.
func TestStatelessIgnoresAckAndCancel(t *testing.T) {
	passed := make(chan *Request, 4)
	p := newStatelessPeer(t, passed)
	p.send(ACK, "ack", "")
	p.send(CANCEL, "cancel", "")
	if res := p.answer(p.sentBy, 200*time.Millisecond); res != nil {
		t.Fatalf("answered:\n%s", res)
	}
	require.Zero(t, p.transactions())

	p.send(INFO, "info", "")
	select {
	case req := <-passed:
		require.Equal(t, INFO, req.Method)
	case <-time.After(2 * time.Second):
		t.Fatal("a request the handler left alone has not reached the application")
	}
	require.Equal(t, 1, p.transactions())
}

// The response goes where a stateful one would: with rport in Via, to the
// port the request came from (RFC 3581 4).
func TestStatelessResponseHonoursRport(t *testing.T) {
	p := newStatelessPeer(t, make(chan *Request, 1))
	p.send(OPTIONS, "rport", ";rport")
	res := p.answer(p.from, 2*time.Second)
	require.NotNil(t, res, "no response at the source port")
	port, _ := res.Via().Params.Get("rport")
	require.Equal(t, fmt.Sprint(p.from.LocalAddr().(*net.UDPAddr).Port), port)
}

// Over TCP the refusal goes by the connection the request came by, and when
// that one is gone, nowhere: the sender is not one to open connections to.
func TestStatelessRefusalOverTCP(t *testing.T) {
	tpl := NewTransportLayer(net.DefaultResolver, NewParser(), nil)
	refused := make(chan struct{})
	txl := NewTransactionLayer(tpl, WithTransactionLayerStatelessHandler(func(req *Request) (*Response, bool) {
		if req.Method == OPTIONS {
			// answered only once the layer has seen the connection go
			defer close(refused)
			for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
				conn, err := tpl.getConnection("tcp", req.Source())
				if err != nil {
					break
				}
				_, _ = conn.TryClose()
			}
		}
		return refuseStateless(req)
	}))
	txl.OnRequest(func(req *Request, tx *ServerTx) { t.Errorf("%s has reached the application", req.Method) })
	listen := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		return l
	}
	node, sentBy := listen(), listen()
	served := make(chan struct{})
	go func() { defer close(served); _ = tpl.ServeTCP(node) }()
	t.Cleanup(func() {
		_, _ = node.Close(), sentBy.Close()
		<-served
		txl.Close()
		_ = tpl.Close()
	})

	conn, err := net.Dial("tcp", node.Addr().String())
	require.NoError(t, err)
	send := func(method RequestMethod, callID string) {
		_, err := conn.Write([]byte(statelessRequest(method, "TCP", sentBy.Addr().String(), callID, "")))
		require.NoError(t, err)
	}
	send(REGISTER, "stay")
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	line, err := bufio.NewReader(conn).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "SIP/2.0 403 Forbidden\r\n", line)

	send(OPTIONS, "leave")
	require.NoError(t, conn.Close())
	<-refused
	require.NoError(t, sentBy.(*net.TCPListener).SetDeadline(time.Now().Add(100*time.Millisecond)))
	if c, err := sentBy.Accept(); err == nil {
		_ = c.Close()
		t.Fatal("a connection opened to a sender that is refused")
	}
}

// The tag depends on everything that tells one request from another, and only
// on that; a To tag the request has is kept.
func TestStatelessTagIdentifiesRequest(t *testing.T) {
	request := func(edit ...string) *Request {
		raw := statelessRequest(INVITE, "UDP", "127.0.0.9:5060", "id", "")
		msg, err := NewParser().ParseSIP([]byte(strings.NewReplacer(edit...).Replace(raw)))
		require.NoError(t, err)
		req := msg.(*Request)
		req.SetTransport("UDP")
		req.SetSource("127.0.0.9:5060")
		return req
	}
	tag := func(req *Request) string {
		got, _ := NewStatelessResponse(req, StatusForbidden, "Forbidden").To().Params.Get("tag")
		return got
	}
	first := tag(request())
	require.Equal(t, first, tag(request()))
	require.Equal(t, first, tag(request("sip:b@127.0.0.1 SIP", "sip:c@127.0.0.1 SIP")), "the tag must not depend on what does not identify the request")
	for what, edit := range map[string][]string{
		"branch":   {"z9hG4bKid", "z9hG4bKother"},
		"Call-ID":  {"Call-ID: id", "Call-ID: other"},
		"From tag": {";tag=1", ";tag=2"},
		"CSeq":     {"CSeq: 1 ", "CSeq: 2 "},
		"sent-by":  {"UDP 127.0.0.9", "UDP 127.0.0.8"},
	} {
		require.NotEqual(t, first, tag(request(edit...)), "another %s, the same tag", what)
	}
	require.Equal(t, "theirs", tag(request("To: <sip:b@127.0.0.1>", "To: <sip:b@127.0.0.1>;tag=theirs")))
}
