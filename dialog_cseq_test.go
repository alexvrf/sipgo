package sipgo

import (
	"testing"

	"github.com/emiago/sipgo/sip"
	"github.com/stretchr/testify/require"
)

// RaiseCSeq lifts the number of new requests and never lowers it; the next
// request within the dialog goes above the raised number (RFC 3261
// 12.2.1.1, 12.2.2).
func TestDialogRaiseCSeq(t *testing.T) {
	client := testClient(t, func(req *sip.Request) *sip.Response {
		return sip.NewResponseFromRequest(req, 200, "OK", nil)
	})
	invite := sip.NewRequest(sip.INVITE, sip.Uri{User: "test", Host: "localhost"})
	invite.AppendHeader(sip.NewHeader("Contact", "<sip:uac@uac.p1.com>"))
	require.NoError(t, clientRequestBuildReq(client, invite))
	resp := sip.NewResponseFromRequest(invite, 200, "OK", nil)
	resp.AppendHeader(sip.NewHeader("Contact", "<sip:uas@uas.p2.com>"))

	s := DialogClientSession{
		UA:     &DialogUA{Client: client},
		Dialog: Dialog{InviteRequest: invite, InviteResponse: resp},
	}
	s.Init()
	seq := invite.CSeq().SeqNo
	require.Equal(t, seq, s.CSEQ())

	require.Equal(t, seq+1000, s.RaiseCSeq(seq+1000))
	require.Equal(t, seq+1000, s.RaiseCSeq(seq+10), "the number went down")
	require.Equal(t, seq+1000, s.CSEQ())

	req := sip.NewRequest(sip.INFO, sip.Uri{User: "uas", Host: "uas.p2.com"})
	s.buildReq(req)
	require.Equal(t, seq+1001, req.CSeq().SeqNo)
	require.Equal(t, seq+1001, s.RaiseCSeq(0))
}
