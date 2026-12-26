package sipgo

import (
	"context"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/siptest"
	"github.com/stretchr/testify/require"
)

// A 2xx to the INVITE that crosses our CANCEL is stored as the session's
// INVITE response, so the caller can ACK it and send BYE. The fate of the
// INVITE client transaction is decided by its final response or by 64*T1,
// not by the response to the CANCEL (RFC 3261 9.1), and every 2xx needs an
// ACK (13.2.2.4). A UAS that has already sent the 2xx answers the CANCEL
// with 481 — its INVITE transaction ended with the 2xx (17.2.1), and a
// CANCEL without a transaction gets 481 (9.2) — or with 200 (RFC 6026), or
// not at all. Before the fix inviteCancel returned on the failed CANCEL
// without reading the INVITE responses, and on a silent UAS it waited for
// the CANCEL's Timer F (32 s), as long as the UAS waits for the ACK.
func TestDialogClientCancelCrossed2xxIsKept(t *testing.T) {
	for _, tc := range []struct {
		name       string
		cancelCode int // 0 — the CANCEL is not answered
	}{
		{"CANCEL 200", 200},
		{"CANCEL 481", 481},
		{"CANCEL unanswered", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acks := make(chan *sip.Request, 4)
			byes := make(chan *sip.Request, 4)
			invites := make(chan *sip.Request, 1)
			inviteTx := make(chan *siptest.ClientTxResponder, 1)
			client := testClientResponder(t, func(req *sip.Request, w *siptest.ClientTxResponder) {
				if req.IsAck() {
					acks <- req
					return
				}
				switch req.Method {
				case sip.INVITE:
					invites <- req
					inviteTx <- w
					w.Receive(sip.NewResponseFromRequest(req, 180, "Ringing", nil))
				case sip.CANCEL:
					// the 200 to the INVITE right at the CANCEL, in its own
					// goroutine, as the transport delivers every message
					inv, tx := <-invites, <-inviteTx
					ok := sip.NewResponseFromRequest(inv, 200, "OK", nil)
					ok.To().Params.Add("tag", "uas-tag")
					ok.AppendHeader(sip.NewHeader("Contact", "<sip:uas@uas.example.com>"))
					go tx.Receive(ok)
					if tc.cancelCode != 0 {
						w.Receive(sip.NewResponseFromRequest(req, tc.cancelCode, "", nil))
					}
				case sip.BYE:
					byes <- req
					w.Receive(sip.NewResponseFromRequest(req, 200, "OK", nil))
				}
			})

			invite := sip.NewRequest(sip.INVITE, sip.Uri{User: "test", Host: "uas.example.com"})
			invite.AppendHeader(sip.NewHeader("Contact", "<sip:uac@uac.example.com>"))
			require.NoError(t, clientRequestBuildReq(client, invite))
			ua := &DialogUA{
				Client:     client,
				ContactHDR: sip.ContactHeader{Address: sip.Uri{User: "uac", Host: "uac.example.com"}},
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			dialog, err := ua.WriteInvite(ctx, invite)
			require.NoError(t, err)

			answered := make(chan error, 1)
			go func() {
				answered <- dialog.WaitAnswer(ctx, AnswerOptions{
					OnResponse: func(res *sip.Response) error {
						if res.StatusCode == 180 {
							cancel()
						}
						return nil
					},
				})
			}()
			start := time.Now()
			select {
			case err := <-answered:
				require.Error(t, err, "the wait was cancelled: the outcome is an error")
			case <-time.After(5 * time.Second):
				t.Fatal("WaitAnswer did not return in 5 s: it waited for the CANCEL, not the INVITE response")
			}
			res := dialog.InviteResponse
			require.NotNil(t, res)
			require.Equal(t, 200, res.StatusCode, "the 2xx crossing the CANCEL is not stored")
			require.Less(t, time.Since(start), 2*time.Second, "the 2xx waited for the CANCEL outcome")

			// ACK with the CSeq of the INVITE (13.2.2.4), then BYE
			bg := context.Background()
			require.NoError(t, dialog.Ack(bg))
			select {
			case ack := <-acks:
				require.Equal(t, invite.CSeq().SeqNo, ack.CSeq().SeqNo, "ACK with a CSeq other than the INVITE's")
			case <-time.After(5 * time.Second):
				t.Fatal("no ACK to the 2xx")
			}
			require.NoError(t, dialog.Bye(bg))
			select {
			case <-byes:
			case <-time.After(5 * time.Second):
				t.Fatal("no BYE after the ACK")
			}
		})
	}
}
