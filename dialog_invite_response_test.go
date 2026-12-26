package sipgo

import (
	"context"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/siptest"
	"github.com/stretchr/testify/require"
)

// The response to the INVITE of a dialog is written by one goroutine while
// another builds an in-dialog request. A B2BUA always works this way: the
// goroutine of the other leg relays a response to the caller, and UPDATE,
// INFO or BYE to the caller goes from its own. buildReq takes From out of
// that response (RFC 3261 12.2.1.1: From of the request is the local URI
// with our tag, and the tag is in the response to the INVITE), and the field
// was read without synchronization while WriteResponse rewrote it. The
// session has a real server transaction behind a UDP listener, so both the
// response and the request go the way they go in a UA.
//
// The test is meant for -race: without the detector the race is not seen,
// and the test only compares tags.
func TestDialogServerRequestWhileResponseWritten(t *testing.T) {
	const rounds = 20
	ua, err := NewUA()
	require.NoError(t, err)
	t.Cleanup(func() { _ = ua.Close() })
	srv, err := NewServer(ua)
	require.NoError(t, err)
	cli, err := NewClient(ua)
	require.NoError(t, err)

	listener, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	peer, err := net.ListenPacket("udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = peer.Close() })
	laddr := listener.LocalAddr().(*net.UDPAddr)

	dialogSrv := NewDialogServerCache(cli, sip.ContactHeader{
		Address: sip.Uri{User: "uas", Host: laddr.IP.String(), Port: laddr.Port},
	})
	result := make(chan error, 1)
	srv.OnInvite(func(req *sip.Request, tx sip.ServerTransaction) {
		var d *DialogServerSession
		result <- func() error {
			var err error
			d, err = dialogSrv.ReadInvite(req, tx)
			if err != nil {
				return err
			}
			tag, _ := d.InviteRequest.To().Params.Get("tag")
			if err := d.WriteResponse(sip.NewResponseFromRequest(d.InviteRequest, sip.StatusRinging, "Ringing", nil)); err != nil {
				return err
			}
			written := make(chan error, 1)
			go func() {
				for range rounds {
					res := sip.NewResponseFromRequest(d.InviteRequest, sip.StatusSessionInProgress, "Session Progress", nil)
					if err := d.WriteResponse(res); err != nil {
						written <- err
						return
					}
				}
				written <- nil
			}()
			for i := range rounds {
				info := sip.NewRequest(sip.INFO, d.InviteRequest.Contact().Address)
				if err := d.WriteRequest(info); err != nil {
					return err
				}
				if got, _ := info.From().Params.Get("tag"); got != tag {
					t.Errorf("INFO %d: From tag %q, responses carry %q", i, got, tag)
				}
			}
			return <-written
		}()
		// The result goes before the final response: WriteResponse waits for
		// the ACK of a non-2xx final response, and the peer sends none, so it
		// returns when the UA is closed.
		if d != nil {
			_ = d.WriteResponse(sip.NewResponseFromRequest(d.InviteRequest, sip.StatusBusyHere, "Busy Here", nil))
		}
	})

	// The listener starts after the handler: starting a goroutine orders
	// everything the test set up before it, receiving through a socket does
	// not, and the detector would take the setup itself for a race.
	go func() { _ = srv.ServeUDP(listener) }()
	paddr := peer.LocalAddr().String()
	invite, _, _ := createTestInvite(t, "sip:uas@"+laddr.String(), "UDP", paddr)
	invite.AppendHeader(&sip.ContactHeader{Address: sip.Uri{User: "uac", Host: "127.0.0.1", Port: peer.LocalAddr().(*net.UDPAddr).Port}})
	_, err = peer.WriteTo([]byte(invite.String()), laddr)
	require.NoError(t, err)
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("INVITE not handled in 10 s")
	}
}

// The same on the client session: WaitAnswer writes the response of the
// callee in its goroutine, while a request in the early dialog (PRACK,
// UPDATE, INFO) is built in another one, and buildReq takes To with the tag
// of the callee from that response (RFC 3261 12.2.1.1, 12.1.2). The test
// waits for the first provisional response (OnResponse), and the rest arrive
// while it sends requests. Eight of them: WaitAnswer gives up after ten
// responses.
func TestDialogClientRequestWhileAnswerArrives(t *testing.T) {
	const rounds = 8
	more := make(chan struct{})
	tagged := func(req *sip.Request, code int, reason string) *sip.Response {
		res := sip.NewResponseFromRequest(req, code, reason, nil)
		res.To().Params.Add("tag", "uas")
		return res
	}
	client := testClientResponder(t, func(req *sip.Request, w *siptest.ClientTxResponder) {
		if !req.IsInvite() {
			w.Receive(sip.NewResponseFromRequest(req, sip.StatusOK, "OK", nil))
			return
		}
		w.Receive(tagged(req, sip.StatusRinging, "Ringing"))
		<-more
		for i := range rounds {
			w.Receive(tagged(req, sip.StatusSessionInProgress, "Session Progress "+strconv.Itoa(i)))
		}
		ok := tagged(req, sip.StatusOK, "OK")
		ok.AppendHeader(&sip.ContactHeader{Address: sip.Uri{User: "uas", Host: "127.0.0.1", Port: 5099}})
		w.Receive(ok)
	})
	dua := DialogUA{Client: client}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	d, err := dua.Invite(ctx, sip.Uri{User: "uas", Host: "127.0.0.1", Port: 5099}, nil)
	require.NoError(t, err)

	first := make(chan struct{})
	var once sync.Once
	answered := make(chan error, 1)
	go func() {
		answered <- d.WaitAnswer(ctx, AnswerOptions{OnResponse: func(r *sip.Response) error {
			once.Do(func() { close(first) })
			return nil
		}})
	}()
	<-first
	close(more)
	for i := range rounds {
		info := sip.NewRequest(sip.INFO, sip.Uri{User: "uas", Host: "127.0.0.1", Port: 5099})
		res, err := d.Do(ctx, info)
		require.NoError(t, err)
		require.Equal(t, sip.StatusOK, res.StatusCode)
		if got, _ := info.To().Params.Get("tag"); got != "uas" {
			t.Errorf("INFO %d: To tag %q, the callee answers with %q", i, got, "uas")
		}
	}
	require.NoError(t, <-answered)
}
