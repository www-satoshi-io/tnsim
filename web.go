package main

import (
	_ "embed"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The built-in control page (GET /sim/) and the read-only routes behind it: /sim/info, /sim/history, /sim/blocks.
// The page is one self-contained file: it loads nothing from anywhere else.

//go:embed web/index.html
var indexHTML []byte

// runInfo describes the run in progress, or the last one; a new value is stored at every change.
type runInfo struct {
	Set         string    `json:"set"`
	Interval    string    `json:"interval"`
	Steps       []runStep `json:"steps"`
	Step        int       `json:"step"` // index of the step in progress; len(steps) once the load has ended
	Started     time.Time `json:"started"`
	StepStarted time.Time `json:"step_started"`
	Ended       string    `json:"ended,omitempty"` // set when the simulator is idle again
	Aborted     bool      `json:"aborted"`
	Txs         uint64    `json:"txs"`       // set when the load has ended
	LoadSecs    float64   `json:"load_secs"` // set when the load has ended
	Note        string    `json:"note,omitempty"`
}

type runStep struct {
	Tps  float64 `json:"tps"`
	Secs float64 `json:"secs"`
}

// history keeps one sample per second for the last hour, so the page's chart survives a reload and every viewer
// sees the same.
type sample struct {
	T         int64   // unix seconds
	Target    float64 // tx/s asked
	Generated uint64  // transactions generated in this second
	Fetched   uint64  // transactions served by POST subtree/:hash/txs in this second
	Height    uint32
}

type history struct {
	mu   sync.RWMutex
	buf  [3600]sample
	n    int // samples stored (up to len(buf))
	next int
}

func (h *history) run(s *Sim) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	lastG, lastP := s.nGen.Load(), s.nPostTx.Load()
	for now := range t.C {
		g, p := s.nGen.Load(), s.nPostTx.Load()
		sm := sample{now.Unix(), s.targetRate(), g - lastG, p - lastP, s.tip.Load().Height}
		lastG, lastP = g, p
		h.mu.Lock()
		h.buf[h.next] = sm
		h.next = (h.next + 1) % len(h.buf)
		if h.n < len(h.buf) {
			h.n++
		}
		h.mu.Unlock()
	}
}

// since returns the samples newer than t, oldest first, as rows [t, target, generated, fetched, height].
func (h *history) since(t int64) [][5]float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([][5]float64, 0, 64)
	for i := 0; i < h.n; i++ {
		sm := h.buf[(h.next-h.n+i+len(h.buf))%len(h.buf)]
		if sm.T > t {
			out = append(out, [5]float64{float64(sm.T), sm.Target, float64(sm.Generated), float64(sm.Fetched), float64(sm.Height)})
		}
	}
	return out
}

// guardControl protects the routes that change something (POST /sim/…) from web pages of other sites: the port has
// no login, so without it any page open in a browser that can reach the simulator could start a load.
//   - A request that names another site as its Origin is refused (requests without one, from curl or scripts, pass).
//   - The Host header must be an IP address, "localhost" or a name given with -allow-host. This stops DNS rebinding,
//     where a page makes its own host name resolve to the simulator's address, so that Origin and Host agree.
func guardControl(next http.Handler, allowHosts map[string]bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/sim/") {
			if !hostAllowed(r.Host, allowHosts) {
				httpErr(w, 403, "this simulator takes control requests only at an IP address or localhost, not at the name "+strconv.Quote(hostName(r.Host))+"; use its IP address or start it with -allow-host "+hostName(r.Host))
				return
			}
			if o := r.Header.Get("Origin"); o != "" {
				if u, err := url.Parse(o); err != nil || !strings.EqualFold(u.Host, r.Host) {
					httpErr(w, 403, "cross-origin request refused")
					return
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

// hostName returns the host of a Host header without port and brackets, in lower case.
func hostName(hostport string) string {
	h := hostport
	if hh, _, err := net.SplitHostPort(hostport); err == nil {
		h = hh
	}
	return strings.ToLower(strings.Trim(h, "[]"))
}

func hostAllowed(hostport string, allow map[string]bool) bool {
	h := hostName(hostport)
	if h == "localhost" || allow[h] {
		return true
	}
	_, err := netip.ParseAddr(h)
	return err == nil
}

func controlRoutes(mux *http.ServeMux, s *Sim, cfg Config, hist *history, kafka, listen string) {
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/sim/", http.StatusFound) })
	mux.HandleFunc("GET /sim", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/sim/", http.StatusFound) })
	mux.HandleFunc("GET /sim/{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; img-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		_, _ = w.Write(indexHTML)
	})
	mux.HandleFunc("GET /sim/info", func(w http.ResponseWriter, r *http.Request) {
		t := s.tun.Load()
		writeJSON(w, 200, map[string]any{
			"version": version, "go": runtime.Version(), "listen": listen, "kafka": kafka, "data": cfg.DataDir,
			"state": cfg.StateFile, "subtree_size": cfg.SubtreeSize, "block_interval_secs": cfg.BlockInterval.Seconds(),
			"keep_blocks": cfg.KeepBlocks, "workers": cfg.Workers, "chain_value": cfg.ChainValue,
			"chains_per_ktps": cfg.ChainsPerKtps, "tx_bytes": chainTxLen, "tx_bytes_d": chainTxLenD, "tx_fee": chainFee,
			"sets":        map[string]any{"A": cfg.Mode.A, "B": cfg.Mode.B, "C": cfg.setC(), "D": cfg.setD()},
			"addresses_a": cfg.Mode.NA,
			"tunables": map[string]any{"persist_base_ms": t.PersistBase.Milliseconds(), "persist_per_mtx_ms": t.PersistPerM.Milliseconds(),
				"dip_secs": t.DipSecs, "dip_frac": t.DipFrac, "slow_secs": t.SlowSecs, "slow_min_ms": t.SlowMin.Milliseconds(),
				"slow_max_ms": t.SlowMax.Milliseconds()},
		})
	})
	mux.HandleFunc("GET /sim/history", func(w http.ResponseWriter, r *http.Request) {
		since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
		w.Header().Set("Content-Type", "application/json")
		rows := hist.since(since)
		b := make([]byte, 0, 32+len(rows)*48)
		b = append(b, `{"columns":["t","target","generated","fetched","height"],"rows":[`...)
		for i, row := range rows {
			if i > 0 {
				b = append(b, ',')
			}
			b = append(b, '[')
			for j, v := range row {
				if j > 0 {
					b = append(b, ',')
				}
				b = strconv.AppendFloat(b, v, 'f', -1, 64)
			}
			b = append(b, ']')
		}
		b = append(b, "]}\n"...)
		_, _ = w.Write(b)
	})
	mux.HandleFunc("GET /sim/blocks", func(w http.ResponseWriter, r *http.Request) {
		n, _ := strconv.Atoi(r.URL.Query().Get("n"))
		if n <= 0 || n > 500 {
			n = 20
		}
		s.chMu.RLock()
		if n > len(s.blocks) {
			n = len(s.blocks)
		}
		recs := append([]blockRec(nil), s.blocks[len(s.blocks)-n:]...)
		s.chMu.RUnlock()
		persisted := s.persist.Load()
		out := make([]map[string]any, 0, len(recs))
		for i := len(recs) - 1; i >= 0; i-- {
			b := recs[i]
			out = append(out, map[string]any{"height": b.Height, "hash": b.Hash.String(), "txs": b.TxCount, "size": b.Size,
				"subtrees": b.Subs, "time": b.Time, "persisted": b.Height <= persisted})
		}
		writeJSON(w, 200, out)
	})
}
