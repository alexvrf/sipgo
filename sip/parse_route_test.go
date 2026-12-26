package sip

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// Route, Record-Route and Refer-To carry an address, and there is no such
// header without one: `Route = "Route" HCOLON route-param *(COMMA
// route-param)`, `route-param = name-addr *( SEMI rr-param )` (RFC 3261 25.1),
// `Refer-To = ("Refer-To" / "r") HCOLON ( name-addr / addr-spec )` (RFC 3515
// 2.1). A value that ends inside "<" or a quoted string, or has nothing in it,
// used to pass with an empty address; the message built back said `<sip:>`,
// which this very parser rejects. Every other address header has rejected all
// of these from the start.
func TestParseRouteWithoutAddressRejected(t *testing.T) {
	parse := func(header string) (Message, error) {
		return NewParser().ParseSIP([]byte("OPTIONS sip:a@b.example SIP/2.0\r\n" + header + "\r\n\r\n"))
	}
	for _, name := range []string{"Route", "Record-Route", "Refer-To", "Contact", "Referred-By"} {
		list := name == "Route" || name == "Record-Route" || name == "Contact"
		values := []string{"", " ", "<sip:a@b.example", `"a <sip:a@b.example>`}
		if list {
			values = append(values, "<sip:a@b.example>,", ",<sip:a@b.example>", "<sip:a@b.example>, ,<sip:c@d.example>")
		}
		for _, value := range values {
			msg, err := parse(name + ": " + value)
			if err != nil {
				continue
			}
			_, again := NewParser().ParseSIP([]byte(msg.String()))
			t.Errorf("%s: %q accepted; built back: %q, parsed again: %v", name, value,
				strings.Split(msg.String(), "\r\n")[1], again)
		}
		msg, err := parse(name + `: "a, b" <sip:a@b.example;lr>, <sip:c@d.example>`)
		if !list {
			continue
		}
		require.NoError(t, err, name)
		require.Len(t, msg.GetHeaders(name), 2, name)
	}
}
