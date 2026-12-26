package sip

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

// StatelessHandler decides on a request that matched no server transaction,
// before one is created for it. handled means the layer is done with the
// request: it sends res — or nothing when res is nil — and keeps no state.
type StatelessHandler func(req *Request) (res *Response, handled bool)

// WithTransactionLayerStatelessHandler makes the layer ask f about every
// request that matches no server transaction.
//
// RFC 3261 8.2.7 describes this mode for requests a UAS refuses without
// knowing the sender: "If unauthenticated requests were handled statefully,
// then malicious floods of unauthenticated requests could create massive
// amounts of transaction state". A refused INVITE otherwise keeps its
// transaction for 64*T1 and has its answer resent up to eleven times.
//
// f builds res with NewStatelessResponse, so that every retransmission of the
// request gets the same To tag. For ACK and CANCEL it returns a nil res: a
// stateless UAS "MUST ignore" both.
func WithTransactionLayerStatelessHandler(f StatelessHandler) TransactionLayerOption {
	return func(txl *TransactionLayer) {
		txl.stateless = f
	}
}

// answerStateless reports whether the stateless handler took the request. The
// response goes by the connection the request came by and no other: the sender
// is not one to open connections to.
func (txl *TransactionLayer) answerStateless(req *Request) bool {
	if txl.stateless == nil {
		return false
	}
	res, handled := txl.stateless(req)
	if !handled || res == nil {
		return handled
	}
	conn, err := txl.tpl.getConnection(NetworkToLower(req.Transport()), req.Source())
	if err == nil {
		err = conn.WriteMsg(res)
		conn.TryClose()
	}
	if err != nil {
		txl.log.Debug("Stateless response not sent", "error", err, "req", req.Short())
	}
	return true
}

// NewStatelessResponse builds a response a UAS sends without keeping state
// (RFC 3261 8.2.7): "To header tags MUST be generated for responses in a
// stateless manner - in a manner that will generate the same tag for the same
// request consistently". NewResponseFromRequest makes up a new tag every time,
// and a retransmitted INVITE would be refused by what looks like another UAS.
func NewStatelessResponse(req *Request, statusCode int, reason string) *Response {
	// the address the response goes to is resolved along with the server
	// transaction (serverRequestConnection); there is none here
	if req.raddr.IP == nil {
		if raddr, err := ResponseAddr(req, NetworkToLower(req.Transport())); err == nil {
			req.raddr = raddr
		}
	}
	res := NewResponseFromRequest(req, statusCode, reason, nil)
	if asked, to := req.To(), res.To(); to != nil && !(asked != nil && asked.Params.Has("tag")) {
		to.Params.Add("tag", statelessTag(req))
	}
	return res
}

// statelessKey makes the tags unpredictable (RFC 3261 19.3 wants them
// cryptographically random); it lives as long as the process.
var statelessKey = func() []byte {
	k := make([]byte, sha256.Size)
	_, _ = rand.Read(k)
	return k
}()

// statelessTag computes the To tag from what identifies the request: the
// server transaction key (17.2.3) with the Call-ID, From tag and CSeq number.
func statelessTag(req *Request) string {
	mac := hmac.New(sha256.New, statelessKey)
	part := func(s string) {
		_, _ = mac.Write([]byte(strconv.Itoa(len(s)) + ":" + s))
	}
	// the layer has made this key already, so there is no error to expect
	key, _ := makeServerTxKey(req, "")
	part(key)
	if h := req.CallID(); h != nil {
		part(h.Value())
	}
	if h := req.From(); h != nil {
		tag, _ := h.Params.Get("tag")
		part(tag)
	}
	if h := req.CSeq(); h != nil {
		part(strconv.FormatUint(uint64(h.SeqNo), 10))
	}
	return hex.EncodeToString(mac.Sum(nil)[:16])
}
