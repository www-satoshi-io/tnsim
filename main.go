// tnsim — a simulated Teranode feed for indexer load tests (2026-12).
//
// It produces what an indexer reads from a Teranode v0.16.1 — the txmeta Kafka topic, subtree announcements on
// the asset websocket, the asset HTTP routes, and the block persister's archive files — for a synthetic regtest
// chain, and skips validation, the UTXO store and block assembly. Transactions are well-formed and chained but
// carry filler unlocking scripts. Bench use on a private network only.
package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// version is set at build time: -ldflags "-X main.version=<git describe>".
var version = "dev"

const usageHead = `tnsim %s — a simulated Teranode feed for indexer load tests

  tnsim [flags]                 run the simulator (asset HTTP + websocket, txmeta Kafka topic, archive files)
  tnsim probe [flags]           stand-in for an indexer's intake: reads a node's feed and verifies every transaction
  tnsim golden <dir>            check the file readers and writers against captures from a real Teranode
  tnsim version

Flags of the simulator:
`

type rampStep struct {
	tps  float64
	secs float64
}

func parseRamp(spec string) ([]rampStep, error) {
	var out []rampStep
	for _, p := range strings.Split(spec, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		a, b, ok := strings.Cut(p, ":")
		if !ok {
			return nil, fmt.Errorf("ramp step %q: want <tps>:<seconds>", p)
		}
		t, e1 := strconv.ParseFloat(a, 64)
		d, e2 := strconv.ParseFloat(b, 64)
		if e1 != nil || e2 != nil || t < 0 || d <= 0 {
			return nil, fmt.Errorf("ramp step %q: bad numbers", p)
		}
		out = append(out, rampStep{t, d})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("empty ramp")
	}
	return out, nil
}

type runner struct {
	s     *Sim
	mu    sync.Mutex
	phase atomic.Value // string
	abort chan struct{}
	kafka *kafkaPub
	run   atomic.Pointer[runInfo] // the run in progress or the last one (nil before the first)
}

func (r *runner) updRun(f func(*runInfo)) {
	c := *r.run.Load()
	f(&c)
	r.run.Store(&c)
}

// start runs one load: the ramp steps with a block every interval, then a final block for what is left, a
// state save, and back to idle.
func (r *runner) start(steps []rampStep, interval time.Duration, set string, tun *Tunables) error {
	if !r.mu.TryLock() {
		return fmt.Errorf("a run is in progress")
	}
	if err := r.s.selectSet(set); err != nil {
		r.mu.Unlock()
		return err
	}
	if n := r.s.lowChains(); n > 0 {
		r.mu.Unlock()
		name := set
		if name == "" {
			name = "A"
		}
		return fmt.Errorf("set %s is used up: %d of its chains have less than %d satoshis left (each got %d at funding and pays %d per transaction); use another set or start a new chain",
			name, n, lowReserve, r.s.cfg.ChainValue, chainFee)
	}
	r.s.lowChain.Store(0)
	r.s.tun.Store(tun)
	log.Printf("run: set %q, block interval %s, %+v", set, interval, *tun)
	r.abort = make(chan struct{})
	info := &runInfo{Set: set, Interval: interval.String(), Started: time.Now().UTC(), StepStarted: time.Now().UTC()}
	if info.Set == "" {
		info.Set = "A"
	}
	for _, st := range steps {
		info.Steps = append(info.Steps, runStep{st.tps, st.secs})
	}
	r.run.Store(info)
	go func() {
		defer r.mu.Unlock()
		s := r.s
		r.phase.Store("load")
		g0, t0 := s.nGen.Load(), time.Now()
		stopBlocks := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTicker(interval)
			defer t.Stop()
			for {
				select {
				case <-t.C:
					s.Cut()
				case <-stopBlocks:
					return
				}
			}
		}()
	steps:
		for i, st := range steps {
			log.Printf("ramp step %d/%d: %.0f tx/s for %.0f s", i+1, len(steps), st.tps, st.secs)
			s.setRate(st.tps)
			r.updRun(func(c *runInfo) { c.Step, c.StepStarted = i, time.Now().UTC() })
			end := time.After(time.Duration(st.secs * float64(time.Second)))
			watch := time.NewTicker(100 * time.Millisecond)
		wait:
			for {
				select {
				case <-end:
					watch.Stop()
					break wait
				case <-r.abort:
					watch.Stop()
					log.Printf("run aborted")
					r.updRun(func(c *runInfo) { c.Aborted = true })
					break steps
				case <-watch.C:
					if id := s.lowChain.Load(); id != 0 {
						watch.Stop()
						note := fmt.Sprintf("the load was ended because chain %d of the set has less than %d satoshis left: the set is used up", id-1, lowReserve)
						log.Printf("run: %s", note)
						r.updRun(func(c *runInfo) { c.Aborted, c.Note = true, note })
						break steps
					}
				}
			}
		}
		s.setRate(0)
		loadSecs := time.Since(t0).Seconds()
		r.phase.Store("flush")
		close(stopBlocks)
		wg.Wait()
		for last := uint64(0); ; { // let the workers' last batches reach the assembler
			time.Sleep(300 * time.Millisecond)
			if g := s.nGen.Load(); g == last && len(s.in) == 0 {
				break
			} else {
				last = g
			}
		}
		n := s.nGen.Load() - g0
		log.Printf("load ended: %d txs in %.1f s (%.0f tx/s average)", n, loadSecs, float64(n)/loadSecs)
		r.updRun(func(c *runInfo) { c.Step, c.Txs, c.LoadSecs = len(c.Steps), n, loadSecs })
		for s.Dirty() {
			<-s.Cut().done
		}
		for s.persist.Load() != s.tip.Load().Height {
			time.Sleep(50 * time.Millisecond)
		}
		if r.kafka != nil {
			r.kafka.Flush()
		}
		if err := saveState(s); err != nil {
			log.Printf("state save failed: %v", err)
		}
		r.updRun(func(c *runInfo) { c.Ended = time.Now().UTC().Format(time.RFC3339) })
		r.phase.Store("idle")
		log.Printf("run complete: %s", s)
	}()
	return nil
}

// ---- state: the chain's headers and every spend chain's tip, so a restart continues the same chain ---------------

type stateHead struct {
	Blocks     int    `json:"blocks"`
	Chains     int    `json:"chains"`
	CbExtra    uint64 `json:"cb_extra"`
	ChainValue uint64 `json:"chain_value"`
	SetA       uint32 `json:"set_a"`
	SetB       uint32 `json:"set_b"`
	AddrsA     uint64 `json:"addresses_a"`
}

func saveState(s *Sim) error {
	if s.cfg.StateFile == "" {
		return nil
	}
	var cbExtra uint64
	s.do(func() { cbExtra = s.cbExtra })
	s.chMu.RLock()
	blocks := append([]blockRec(nil), s.blocks...)
	s.chMu.RUnlock()
	f, err := os.Create(s.cfg.StateFile + ".tmp")
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(f, 1<<20)
	hd, _ := json.Marshal(stateHead{len(blocks), len(s.chains), cbExtra, s.cfg.ChainValue, s.cfg.Mode.A, s.cfg.Mode.B, s.cfg.Mode.NA})
	w.Write(hd)
	w.WriteByte('\n')
	var b [128]byte
	for _, r := range blocks {
		copy(b[0:], r.Header[:])
		binary.LittleEndian.PutUint64(b[80:], r.TxCount)
		binary.LittleEndian.PutUint64(b[88:], r.Size)
		binary.LittleEndian.PutUint32(b[96:], uint32(r.Subs))
		w.Write(b[:100])
	}
	for i := range s.chains {
		c := &s.chains[i]
		copy(b[0:], c.prev[:])
		binary.LittleEndian.PutUint64(b[32:], c.value)
		binary.LittleEndian.PutUint64(b[40:], c.n)
		binary.LittleEndian.PutUint32(b[48:], c.vout)
		w.Write(b[:52])
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(s.cfg.StateFile+".tmp", s.cfg.StateFile)
}

func loadState(s *Sim) (bool, error) {
	f, err := os.Open(s.cfg.StateFile)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	line, err := r.ReadBytes('\n')
	if err != nil {
		return false, err
	}
	var hd stateHead
	if err := json.Unmarshal(line, &hd); err != nil {
		return false, err
	}
	if hd.ChainValue != s.cfg.ChainValue || hd.SetA != s.cfg.Mode.A || hd.SetB != s.cfg.Mode.B || hd.AddrsA != s.cfg.Mode.NA {
		return false, fmt.Errorf("state was written with other -chain-value/-chains-a/-chains-b/-addresses-a settings (%+v)", hd)
	}
	var b [128]byte
	s.blocks = s.blocks[:0]
	for i := 0; i < hd.Blocks; i++ {
		if _, err := io.ReadFull(r, b[:100]); err != nil {
			return false, err
		}
		var rec blockRec
		copy(rec.Header[:], b[:80])
		rec.Hash, rec.Height = dsha(b[:80]), uint32(i)
		rec.TxCount, rec.Size = binary.LittleEndian.Uint64(b[80:]), binary.LittleEndian.Uint64(b[88:])
		rec.Subs = int(binary.LittleEndian.Uint32(b[96:]))
		rec.Time, rec.Nonce = binary.LittleEndian.Uint32(b[68:]), binary.LittleEndian.Uint32(b[76:])
		if i > 0 && string(rec.Header[4:36]) != string(s.blocks[i-1].Hash[:]) {
			return false, fmt.Errorf("state: header %d does not link", i)
		}
		s.blocks = append(s.blocks, rec)
		s.byBlock[rec.Hash] = uint32(i)
	}
	s.chains = make([]chainState, hd.Chains)
	for i := range s.chains {
		if _, err := io.ReadFull(r, b[:52]); err != nil {
			return false, err
		}
		c := &s.chains[i]
		copy(c.prev[:], b[:32])
		c.value, c.n, c.vout = binary.LittleEndian.Uint64(b[32:]), binary.LittleEndian.Uint64(b[40:]), binary.LittleEndian.Uint32(b[48:])
	}
	tip := &s.blocks[len(s.blocks)-1]
	s.tip.Store(tip)
	s.persist.Store(tip.Height)
	s.height, s.cbExtra = tip.Height, hd.CbExtra
	return true, nil
}

func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds | log.LUTC)
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "golden":
			os.Exit(goldenMain(os.Args[2:]))
		case "probe":
			os.Exit(probeMain(os.Args[2:]))
		case "version", "-version", "--version":
			fmt.Printf("tnsim %s (%s)\n", version, runtime.Version())
			return
		}
	}
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), usageHead, version)
		flag.PrintDefaults()
	}
	var cfg Config
	var tun Tunables
	var setA, setB, setC int
	listen := flag.String("listen", "127.0.0.1:8090", "asset HTTP, websocket and control page address; it has no login, so open it only to a private network")
	brokers := flag.String("kafka", "", "Kafka brokers for the txmeta topic (empty: no Kafka); a broker of its own, NEVER one a real node uses")
	topic := flag.String("kafka-topic", "txmeta", "txmeta topic")
	parts := flag.Int("kafka-partitions", 32, "partitions when the topic is created")
	retention := flag.String("kafka-retention-ms", "900000", "retention.ms when the topic is created")
	flag.StringVar(&cfg.DataDir, "data", "", "archive root (blockstore/, subtreestore/); empty: no files")
	flag.StringVar(&cfg.StateFile, "state", "", "chain state file (resume the same chain after a restart)")
	flag.IntVar(&cfg.SubtreeSize, "subtree-size", 32768, "leaves per subtree (power of two)")
	flag.DurationVar(&cfg.BlockInterval, "block-interval", 60*time.Second, "block interval during a run")
	flag.DurationVar(&tun.PersistBase, "persist-base", 3*time.Second, "archive delay after a block: fixed part")
	flag.DurationVar(&tun.PersistPerM, "persist-per-mtx", 700*time.Millisecond, "archive delay: per million transactions")
	flag.IntVar(&cfg.KeepBlocks, "keep-blocks", 3, "persisted blocks whose transactions stay in memory")
	flag.IntVar(&cfg.Workers, "workers", max(2, runtime.NumCPU()/2), "generator goroutines")
	flag.IntVar(&setA, "chains-a", 64000, "set A: chains paying to -addresses-a addresses (the tx-blaster's shape)")
	flag.IntVar(&setB, "chains-b", 0, "set B: chains with one address each")
	flag.IntVar(&setC, "chains-c", 0, "set C: chains paying to a new address per transaction")
	flag.Uint64Var(&cfg.Mode.NA, "addresses-a", 2, "addresses of set A")
	flag.Uint64Var(&cfg.ChainValue, "chain-value", 10_000_000, "satoshis per chain at funding")
	flag.Float64Var(&cfg.ChainsPerKtps, "chains-per-ktps", 640, "active chains per 1,000 tx/s (0: all funded chains)")
	flag.Float64Var(&tun.DipSecs, "dip-secs", 0, "after each block the intake runs at -dip-frac for this long (0: off)")
	flag.Float64Var(&tun.DipFrac, "dip-frac", 0.28, "intake fraction during the post-block dip")
	flag.Float64Var(&tun.SlowSecs, "slow-secs", 0, "after each block POST subtree/txs answers are slow for this long (0: off)")
	flag.DurationVar(&tun.SlowMin, "slow-min", 600*time.Millisecond, "slow answer: minimum")
	flag.DurationVar(&tun.SlowMax, "slow-max", 1500*time.Millisecond, "slow answer: maximum")
	runSet := flag.String("set", "A", "chain set of a -ramp run")
	flag.StringVar(&cfg.MinerTag, "miner", "/tnsim/", "miner tag in header JSON")
	ramp := flag.String("ramp", "", "start a run at once: <tps>:<seconds>[,<tps>:<seconds>…] (otherwise POST /sim/run)")
	exitAfter := flag.Bool("exit-after-run", false, "exit when the -ramp run is complete")
	flag.Parse()
	if cfg.SubtreeSize&(cfg.SubtreeSize-1) != 0 || cfg.SubtreeSize < 2 || cfg.SubtreeSize > 1<<24 {
		log.Fatalf("-subtree-size must be a power of two up to 2^24")
	}
	if setA < 0 || setB < 0 || setC < 0 || cfg.Mode.NA == 0 || setA+setB+setC == 0 {
		log.Fatalf("-chains-a/-b/-c must not be negative, one must be set, and -addresses-a must be at least 1")
	}
	cfg.Mode.A, cfg.Mode.B, cfg.Chains = uint32(setA), uint32(setB), setA+setB+setC

	s := NewSim(cfg)
	s.tun.Store(&tun)
	resumed, err := loadState(s)
	if err != nil {
		log.Fatalf("state: %v", err)
	}
	if resumed {
		log.Printf("resumed chain at height %d with %d chains", s.tip.Load().Height, len(s.chains))
	}
	var kp *kafkaPub
	if *brokers != "" {
		if kp, err = newKafka(*brokers, *topic, *parts, *retention, s); err != nil {
			log.Fatalf("kafka: %v", err)
		}
		s.kafka = kp
	}
	hub, wsHandler, err := newWS()
	if err != nil {
		log.Fatalf("websocket: %v", err)
	}
	s.ws = hub
	r := &runner{s: s, kafka: kp}
	r.phase.Store("start")

	mux := http.NewServeMux()
	mux.Handle("/", s.Handler(wsHandler))
	mux.HandleFunc("POST /sim/run", func(w http.ResponseWriter, q *http.Request) {
		steps, err := parseRamp(q.URL.Query().Get("ramp"))
		if err != nil {
			httpErr(w, 400, err.Error())
			return
		}
		iv := cfg.BlockInterval
		if v := q.URL.Query().Get("interval"); v != "" {
			if iv, err = time.ParseDuration(v); err != nil || iv < time.Second {
				httpErr(w, 400, "interval: a duration of at least 1s")
				return
			}
		}
		t := *s.tun.Load()
		qs := q.URL.Query()
		for name, dst := range map[string]*time.Duration{"persist_base": &t.PersistBase, "persist_per_mtx": &t.PersistPerM, "slow_min": &t.SlowMin, "slow_max": &t.SlowMax} {
			if v := qs.Get(name); v != "" {
				if *dst, err = time.ParseDuration(v); err != nil {
					httpErr(w, 400, name+": a duration")
					return
				}
			}
		}
		for name, dst := range map[string]*float64{"dip_secs": &t.DipSecs, "dip_frac": &t.DipFrac, "slow_secs": &t.SlowSecs} {
			if v := qs.Get(name); v != "" {
				if *dst, err = strconv.ParseFloat(v, 64); err != nil {
					httpErr(w, 400, name+": a number")
					return
				}
			}
		}
		t.PostStd = qs.Get("post_std") == "1"
		if r.phase.Load() != "idle" {
			httpErr(w, 409, "not idle")
			return
		}
		if err := r.start(steps, iv, qs.Get("set"), &t); err != nil {
			httpErr(w, 409, err.Error())
			return
		}
		writeJSON(w, 200, map[string]any{"started": true, "steps": len(steps)})
	})
	mux.HandleFunc("POST /sim/stop", func(w http.ResponseWriter, q *http.Request) {
		if r.phase.Load() == "load" {
			select {
			case <-r.abort:
			default:
				close(r.abort)
			}
		}
		writeJSON(w, 200, map[string]any{"phase": r.phase.Load()})
	})
	mux.HandleFunc("GET /sim/phase", func(w http.ResponseWriter, q *http.Request) {
		st := s.Stats()
		st["phase"] = r.phase.Load()
		st["now"] = time.Now().UTC()
		if ri := r.run.Load(); ri != nil {
			st["run"] = ri
		}
		writeJSON(w, 200, st)
	})
	hist := &history{}
	go hist.run(s)
	controlRoutes(mux, s, cfg, hist, *brokers, *listen)
	srv := &http.Server{Addr: *listen, Handler: sameOrigin(mux), ReadHeaderTimeout: 10 * time.Second}
	if h, _, err := net.SplitHostPort(*listen); err != nil || !(h == "localhost" || net.ParseIP(h).IsLoopback()) {
		log.Printf("WARNING: listening on %s without any login: everyone who can reach this address can start a load", *listen)
	}
	go func() { log.Fatalf("http: %v", srv.ListenAndServe()) }()

	s.Run()
	if have := len(s.chains); have < cfg.Chains {
		if have > 0 && have < setA+setB {
			log.Fatalf("state has %d chains: only set C can grow", have)
		}
		s.chains = append(s.chains, make([]chainState, cfg.Chains-have)...)
		s.fund(have, cfg.Chains)
		if err := saveState(s); err != nil {
			log.Printf("state save failed: %v", err)
		}
	}
	for _, set := range []string{"A", "B", "C"} {
		if s.selectSet(set) == nil {
			break
		}
	}
	s.StartWorkers()
	r.phase.Store("idle")
	log.Printf("tnsim %s ready on %s: %s; %d chains, %d workers, subtrees of %d", version, *listen, s, len(s.chains), cfg.Workers, cfg.SubtreeSize)

	go func() { // one line per 10 s while something moves
		var lastG, lastP uint64
		for range time.Tick(10 * time.Second) {
			g, p := s.nGen.Load(), s.nPostTx.Load()
			if g != lastG || p != lastP {
				log.Printf("%s: generated %.0f tx/s, served by POST %.0f tx/s, kafka records %d (errors %d), queue %d, behind %d, height %d/%d",
					r.phase.Load(), float64(g-lastG)/10, float64(p-lastP)/10, s.nKafkaRec.Load(), s.nKafkaErr.Load(),
					len(s.in), s.nBehind.Load(), s.tip.Load().Height, s.persist.Load())
			}
			lastG, lastP = g, p
		}
	}()

	if *ramp != "" {
		steps, err := parseRamp(*ramp)
		if err != nil {
			log.Fatal(err)
		}
		if err := r.start(steps, cfg.BlockInterval, *runSet, &tun); err != nil {
			log.Fatal(err)
		}
		if *exitAfter {
			time.Sleep(time.Second)
			for r.phase.Load() != "idle" {
				time.Sleep(200 * time.Millisecond)
			}
			return
		}
	}
	sig := make(chan os.Signal, 2)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	log.Printf("signal: stopping")
	if r.phase.Load() == "load" {
		close(r.abort)
	}
	for r.phase.Load() != "idle" {
		time.Sleep(200 * time.Millisecond)
	}
	if err := saveState(s); err != nil {
		log.Printf("state save failed: %v", err)
	}
}
