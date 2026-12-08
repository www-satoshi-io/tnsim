package main

import (
	"bytes"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestGolden runs the checks of `tnsim golden` against the captures from a real Teranode v0.16.1 in
// testdata/golden: the file readers and writers must reproduce the node's files byte for byte.
func TestGolden(t *testing.T) {
	if rc := goldenMain([]string{"testdata/golden"}); rc != 0 {
		t.Fatalf("golden checks failed (exit code %d)", rc)
	}
}

func TestParseRamp(t *testing.T) {
	steps, err := parseRamp("100000:240, 150000:240,200000:60")
	if err != nil || len(steps) != 3 || steps[1].tps != 150000 || steps[2].secs != 60 {
		t.Fatalf("good ramp: %v %v", steps, err)
	}
	if _, err := parseRamp("0:5"); err != nil {
		t.Errorf("a pause step was refused: %v", err)
	}
	for _, bad := range []string{"", "100000", "x:10", "100:0", "-5:10", "NaN:10", "100:NaN", "inf:10", "+Inf:10",
		"100:inf", "1e12:10", "100:1e12"} {
		if _, err := parseRamp(bad); err == nil {
			t.Errorf("ramp %q was accepted", bad)
		}
	}
}

func TestTunablesCheck(t *testing.T) {
	ok := Tunables{PersistBase: 3 * time.Second, DipSecs: 18, DipFrac: 0.28, SlowSecs: 20, SlowMin: time.Second, SlowMax: 2 * time.Second}
	if err := ok.check(); err != nil {
		t.Fatalf("good settings refused: %v", err)
	}
	for name, f := range map[string]func(*Tunables){
		"dip_frac NaN":      func(c *Tunables) { c.DipFrac = math.NaN() },
		"dip_frac above 1":  func(c *Tunables) { c.DipFrac = 1.5 },
		"dip_secs infinite": func(c *Tunables) { c.DipSecs = math.Inf(1) },
		"slow_secs below 0": func(c *Tunables) { c.SlowSecs = -1 },
		"persist_base < 0":  func(c *Tunables) { c.PersistBase = -time.Second },
	} {
		c := ok
		f(&c)
		if c.check() == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}

// The reserves of the smallest generator thread's share must cover three top-ups, whatever the set's size.
func TestReserveFor(t *testing.T) {
	if got := reserveFor(64000, 28, 32768, chainFee); got != minReserveTxs*chainFee {
		t.Errorf("default set: reserve %d, want the minimum %d", got, minReserveTxs*chainFee)
	}
	for _, c := range []struct{ n, workers, subtree int }{{2, 2, 32768}, {100, 28, 32768}, {3, 2, 1024}, {64000, 28, 32768}, {28, 28, 1 << 20}, {5, 1, 2}} {
		txs := int(reserveFor(c.n, c.workers, c.subtree, chainFee) / chainFee)
		share, perThread := c.n/c.workers, (c.subtree+c.workers-1)/c.workers
		if txs < minReserveTxs || share*txs < 3*perThread {
			t.Errorf("%d chains, %d threads, subtrees of %d: a reserve of %d transactions does not cover three top-ups of %d on %d chains",
				c.n, c.workers, c.subtree, txs, perThread, share)
		}
	}
}

// A worn chain does not make a set unusable; too few chains for the rate do.
func TestShortThread(t *testing.T) {
	s := &Sim{cfg: Config{Workers: 2, SubtreeSize: 32768, ChainsPerKtps: 640}}
	res := reserveFor(2000, 2, 32768, chainFee)
	s.chains = make([]chainState, 2000)
	for i := range s.chains {
		s.chains[i].value = 10_000_000
	}
	s.chains[0].value = res - 1 // worn
	if sh := s.shortThread(0, 2000, 300000); sh != nil {
		t.Errorf("one worn chain of 2,000 made the set short: %+v", *sh)
	}
	for i := 1000; i < 1101; i++ { // 101 of the second thread's 1,000 chains
		s.chains[i].value = res - 1
	}
	sh := s.shortThread(0, 2000, 300000) // every chain is asked for at this rate
	if sh == nil || sh.thread != 1 || sh.live != 899 || sh.need != 1000 {
		t.Errorf("101 worn chains of a thread's 1,000 at full use: %+v", sh)
	}
	if sh := s.shortThread(0, 2000, 1000); sh != nil { // 640 chains asked for, 320 a thread
		t.Errorf("a rate that asks for 320 chains of a thread with 899 left was refused: %+v", *sh)
	}
	for i := 1000; i < 2000; i++ {
		s.chains[i].value = res - 1
	}
	if sh := s.shortThread(0, 2000, 0); sh == nil || sh.live != 0 {
		t.Errorf("a thread without chains passed: %+v", sh)
	}
	for need, least := range map[int]int{0: 1, 1: 1, 2: 2, 10: 9, 11: 10, 1000: 900, 4000: 3600} {
		if !enough(least, need) || enough(least-1, need) {
			t.Errorf("enough: %d chains asked for should need at least %d", need, least)
		}
	}
}

// Set D lies behind set C; its transactions cost one satoshi more and are 34 bytes longer.
func TestSetD(t *testing.T) {
	s := &Sim{cfg: Config{Workers: 2, SubtreeSize: 32768, Mode: AddrMode{A: 10, B: 20, NA: 2, DFrom: 60, HasD: true}}}
	s.chains = make([]chainState, 100)
	for name, want := range map[string][2]int64{"A": {0, 10}, "B": {10, 30}, "C": {30, 60}, "D": {60, 100}} {
		if lo, hi, err := s.setRange(name); err != nil || lo != want[0] || hi != want[1] {
			t.Errorf("set %s: chains %d..%d (%v), want %d..%d", name, lo, hi, err, want[0], want[1])
		}
	}
	m := s.cfg.Mode
	if m.cost(59) != chainFee || m.cost(60) != chainFee+dustValue || m.txLen(59) != chainTxLen || m.txLen(60) != chainTxLenD {
		t.Errorf("cost and length of sets C and D")
	}
	if s.reserveOf(60, 100) != s.reserveOf(30, 70)/chainFee*(chainFee+dustValue) {
		t.Errorf("the reserve of set D must count its dearer transactions")
	}
	s.cfg.Mode.HasD = false
	if lo, hi, err := s.setRange("C"); err != nil || lo != 30 || hi != 100 {
		t.Errorf("without set D, set C runs to the last chain: %d..%d (%v)", lo, hi, err)
	}
	if _, _, err := s.setRange("D"); err == nil {
		t.Errorf("set D without chains was accepted")
	}
	// the chain of a set-D transaction: each spends output 0 of the one before, and the unspent outputs' addresses differ
	rng := wyrand(3)
	c := chainState{value: 10_000_000, n: 1}
	var a, b [chainTxLenD]byte
	ida := buildChainTx(a[:], 70, &c, m, &rng)
	buildChainTx(b[:], 70, &c, m, &rng)
	if !bytes.Equal(b[offPrev:offPrev+32], ida[:]) || b[offVout] != 0 || bytes.Equal(a[offDust+12:offDust+32], b[offDust+12:offDust+32]) ||
		!bytes.Equal(a[offPkh:offPkh+20], b[offPkh:offPkh+20]) || c.value != 10_000_000-2*(chainFee+dustValue) {
		t.Errorf("set-D chain: wrong previous output, addresses or value")
	}
}

func TestHostAllowed(t *testing.T) {
	allow := map[string]bool{"sim.internal": true}
	for host, want := range map[string]bool{
		"127.0.0.1:8090": true, "127.0.0.1": true, "[::1]:8090": true, "localhost:8090": true, "LOCALHOST": true,
		"10.20.30.40:8090": true, "sim.internal:8090": true, "SIM.internal": true,
		"evil.example:8090": false, "evil.example": false, "": false, "127.0.0.1.evil.example:8090": false,
	} {
		if got := hostAllowed(host, allow); got != want {
			t.Errorf("host %q: allowed %v, want %v", host, got, want)
		}
	}
}

// Control requests are refused from another site's page, also when it has made its own name resolve to the simulator.
func TestGuardControl(t *testing.T) {
	h := guardControl(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(204) }), nil)
	for _, c := range []struct {
		name, method, path, host, origin string
		want                             int
	}{
		{"script without an Origin", "POST", "/sim/run", "127.0.0.1:8090", "", 204},
		{"the control page itself", "POST", "/sim/run", "127.0.0.1:8090", "http://127.0.0.1:8090", 204},
		{"another site's page", "POST", "/sim/run", "127.0.0.1:8090", "http://evil.example", 403},
		{"DNS rebinding: Origin and Host agree", "POST", "/sim/run", "evil.example:8090", "http://evil.example:8090", 403},
		{"a host name without an Origin", "POST", "/sim/stop", "evil.example:8090", "", 403},
		{"reading is not guarded", "GET", "/sim/phase", "evil.example:8090", "", 204},
		{"the asset API is not guarded", "POST", "/api/v1/subtree/00/txs", "sim.example:8090", "http://other.example", 204},
	} {
		r := httptest.NewRequest(c.method, "http://"+c.host+c.path, nil)
		r.Host = c.host
		if c.origin != "" {
			r.Header.Set("Origin", c.origin)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != c.want {
			t.Errorf("%s: HTTP %d, want %d", c.name, w.Code, c.want)
		}
	}
}

func TestMerkleRoot(t *testing.T) {
	leaf := func(b byte) []byte { return bytes.Repeat([]byte{b}, 32) }
	pair := func(a, b []byte) []byte { h := dsha(append(append([]byte(nil), a...), b...)); return h[:] }
	a, b, c := leaf(1), leaf(2), leaf(3)
	if got := merkleRoot(a); !bytes.Equal(got[:], a) {
		t.Errorf("one leaf: the root must be the leaf")
	}
	if got := merkleRoot(append(append([]byte(nil), a...), b...)); !bytes.Equal(got[:], pair(a, b)) {
		t.Errorf("two leaves")
	}
	three := append(append(append([]byte(nil), a...), b...), c...)
	if got := merkleRoot(three); !bytes.Equal(got[:], pair(pair(a, b), pair(c, c))) {
		t.Errorf("three leaves: the last node of an odd level must be paired with itself")
	}
}

// The parsers read what a node sends and what an archive holds: cut-short or absurd input must be refused, not crash.
func TestParsersMalformed(t *testing.T) {
	rd := func(name string) []byte {
		b, err := os.ReadFile(filepath.Join("testdata", "golden", name))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	// a length field of 2^64-1 where the unlocking script, an output script and the previous script would start
	std := rd("txs4.bin")
	ef := rd("tx1.bin")
	huge := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	if l := txLen(append(append([]byte(nil), std[:41]...), huge...)); l != 0 {
		t.Errorf("txLen accepted a transaction with an absurd length field (%d)", l)
	}
	for _, in := range [][]byte{
		append(append([]byte(nil), std[:41]...), huge...),
		append(append([]byte(nil), ef[:47]...), huge...),
		append(append(append([]byte(nil), ef[:10]...), 0xfe, 0xff, 0xff, 0xff, 0xff), ef[11:]...), // 4 billion inputs
	} {
		if _, used := efToStd(in, nil); used != 0 {
			t.Errorf("efToStd accepted a transaction with an absurd length field (%d)", used)
		}
	}
	for n := 0; n < len(ef); n++ { // every cut of a real transaction
		if l := txLen(std[:min(n, len(std))]); l > n {
			t.Fatalf("txLen read %d bytes of %d", l, n)
		}
		if _, used := efToStd(ef[:n], nil); used != 0 {
			t.Fatalf("efToStd accepted a transaction cut at %d of %d bytes", n, len(ef))
		}
	}
	blk := rd("259.block")
	for n := 0; n < len(blk); n++ {
		if _, err := parseBlockFile(blk[:n]); err == nil {
			t.Fatalf("parseBlockFile accepted a file cut at %d of %d bytes", n, len(blk))
		}
	}
	st := rd("st259.subtree")
	for _, n := range []int{0, 8, 63, 64, 71, 72, 100, len(st) - 1} {
		if _, _, _, _, _, _, err := parseSubtreeFile(st[:n]); err == nil {
			t.Errorf("parseSubtreeFile accepted a file cut at %d of %d bytes", n, len(st))
		}
	}
	bad := append([]byte(nil), st[:72]...)
	copy(bad[56:], huge[:8]) // node count 2^64-1
	if _, _, _, _, _, _, err := parseSubtreeFile(bad); err == nil {
		t.Errorf("parseSubtreeFile accepted an absurd node count")
	}
	sd := rd("st259.subtreeData")
	if _, _, err := subtreeDataTxids(sd[:len(sd)-1]); err == nil {
		t.Errorf("subtreeDataTxids accepted a file cut short")
	}
}
