package sipgo

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/emiago/sipgo/siptest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// byeResponder answers INVITE with 200 and each BYE with the next scripted
// sequence of status codes.
type byeResponder struct {
	mu   sync.Mutex
	byes [][]int
	sent []*sip.Request
}

func (r *byeResponder) respond(req *sip.Request, w *siptest.ClientTxResponder) {
	if req.Method != sip.BYE {
		w.Receive(sip.NewResponseFromRequest(req, 200, "OK", nil))
		return
	}
	r.mu.Lock()
	r.sent = append(r.sent, req)
	codes := r.byes[0]
	r.byes = r.byes[1:]
	r.mu.Unlock()
	for _, code := range codes {
		w.Receive(sip.NewResponseFromRequest(req, code, "", nil))
	}
}

// byeOutcomes runs a BYE answered 100 then 200, a BYE answered 100 then
// 500 and its retry answered 200 through write.
func byeOutcomes(t *testing.T, r *byeResponder, write func(ctx context.Context) error, state func() sip.DialogState) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// RFC 3261 17.1.2.2: a provisional response moves the transaction to
	// Proceeding, the outcome is the final one
	r.byes = [][]int{{100, 500}, {100, 200}}
	err := write(ctx)
	var resErr ErrDialogResponse
	require.True(t, errors.As(err, &resErr), "100 then 500: %v", err)
	assert.Equal(t, 500, resErr.Res.StatusCode, "the final response is the outcome, not the provisional one")
	assert.NotEqual(t, sip.DialogStateEnded, state(), "a failed BYE does not end the dialog")

	// RFC 3261 21.5.1: after 500 the request may be retried; the retry goes
	// out and its final response ends the dialog
	require.NoError(t, write(ctx), "100 then 200 on the retry")
	assert.Equal(t, sip.DialogStateEnded, state())
	assert.Len(t, r.sent, 2)
}

func TestDialogClientByeWaitsFinalResponse(t *testing.T) {
	r := &byeResponder{}
	client := testClientResponder(t, r.respond)
	dua := DialogUA{Client: client}
	d, err := dua.Invite(context.TODO(), sip.Uri{User: "test", Host: "localhost"}, nil)
	require.NoError(t, err)
	require.NoError(t, d.WaitAnswer(context.TODO(), AnswerOptions{}))
	require.NoError(t, d.Ack(context.TODO()))

	byeOutcomes(t, r, func(ctx context.Context) error {
		return d.WriteBye(ctx, newByeRequestUAC(d.InviteRequest, d.InviteResponse, nil))
	}, func() sip.DialogState { return sip.DialogState(d.state.Load()) })
}

func TestDialogServerByeWaitsFinalResponse(t *testing.T) {
	r := &byeResponder{}
	cli := testClientResponder(t, r.respond)
	uasContact := sip.ContactHeader{
		Address: sip.Uri{User: "test", Host: "127.0.0.200", Port: 5099},
	}
	dialogSrv := NewDialogServerCache(cli, uasContact)

	invite, _, _ := createTestInvite(t, "sip:uas@127.0.0.1", "udp", "127.0.0.1:5090")
	invite.AppendHeader(&sip.ContactHeader{Address: sip.Uri{Host: "uas", Port: 1234}})
	d, err := dialogSrv.ReadInvite(invite, siptest.NewServerTxRecorder(invite))
	require.NoError(t, err)
	// the dialog is confirmed: 200 sent and acknowledged
	d.InviteResponse = sip.NewResponseFromRequest(invite, 200, "OK", nil)
	d.setState(sip.DialogStateConfirmed)

	byeOutcomes(t, r, func(ctx context.Context) error {
		bye := sip.NewRequest(sip.BYE, invite.Contact().Address)
		return d.WriteBye(ctx, bye)
	}, func() sip.DialogState { return sip.DialogState(d.state.Load()) })
}
