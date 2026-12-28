package sip

import (
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"
)

// ownProcess runs the calling test in a process of its own and reports
// whether the caller is that process; a test that changes the transaction
// timers does so only there.
//
// The timers are package variables, read by every live transaction
// without synchronisation, so changing them while another test's
// transactions are still around is a data race — and transactions outlive
// their tests (a client transaction waits out Timer D, 32 s). A test that
// set a timer and did not put it back also changed every test after it:
// TestUDPUAS leaves Timer_L at 10 ms, and a test of 2xx retransmission
// fails on a repeated run. A fresh process sets them before its first
// transaction, which the race detector accepts, and exits with them.
//
// Usage, first line of the test:
//
//	if !ownProcess(t) {
//		return
//	}
func ownProcess(t *testing.T) bool {
	t.Helper()
	const env = "SIPGO_OWN_PROCESS"
	if os.Getenv(env) == t.Name() {
		return true
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.count=1", "-test.v")
	cmd.Env = append(os.Environ(), env+"="+t.Name())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s in its own process: %v\n%s", t.Name(), err, out)
	}
	// a pattern that matched nothing also exits 0: the test would check
	// nothing and pass
	if !strings.Contains(string(out), "--- PASS: "+t.Name()+" ") {
		t.Fatalf("%s did not run in its own process:\n%s", t.Name(), out)
	}
	return false
}

// ownTimers is ownProcess with T1, T2 and T4 set in that process.
func ownTimers(t *testing.T, t1, t2, t4 time.Duration) bool {
	t.Helper()
	if !ownProcess(t) {
		return false
	}
	SetTimers(t1, t2, t4)
	return true
}
