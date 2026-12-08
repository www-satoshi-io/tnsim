package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// File magics of Teranode's pkg/fileformat (8 bytes, space padded).
const (
	magicBlock       = "B-1.0   "
	magicSubtree     = "S-1.0   "
	magicSubtreeData = "SD-1.0  "
)

const regtestBits = 0x207fffff

// Regtest genesis header (hash 0f9188f1…e206).
var genesisHeader = func() [80]byte {
	var h [80]byte
	binary.LittleEndian.PutUint32(h[0:], 1)
	mr, _ := hashFromStr("4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b")
	copy(h[36:], mr[:])
	binary.LittleEndian.PutUint32(h[68:], 1296688602)
	binary.LittleEndian.PutUint32(h[72:], regtestBits)
	binary.LittleEndian.PutUint32(h[76:], 2)
	return h
}()

type Config struct {
	DataDir       string // archive root (blockstore/, subtreestore/)
	StateFile     string
	SubtreeSize   int
	BlockInterval time.Duration
	KeepBlocks    int // blocks whose subtrees stay in memory after they are persisted
	Workers       int
	Chains        int
	ChainValue    uint64
	ChainsPerKtps float64 // active chains per 1,000 tx/s (0 = all)
	Mode          AddrMode
	MinerTag      string
}

// Tunables model the node's behaviour around a block; they can change between runs (POST /sim/run).
type Tunables struct {
	PersistBase time.Duration // archive visible this long after the block …
	PersistPerM time.Duration // … plus this per million transactions
	DipSecs     float64       // after each block the intake runs at DipFrac of the rate for this long (0 = off)
	DipFrac     float64
	SlowSecs    float64 // after each block POST subtree/txs answers take SlowMin..SlowMax for this long (0 = off)
	SlowMin     time.Duration
	SlowMax     time.Duration
	PostStd     bool // POST subtree/txs always answers standard format
}

// batch is a run of transactions from one worker, in dependency order.
type batch struct {
	n    int
	ids  []byte   // n*32
	body []byte   // standard-format transactions back to back
	lens []uint32 // nil: every transaction is tl bytes long
	tl   int
	fees []uint32 // nil: every fee is chainFee
	done chan struct{}
	key  []byte // txmeta Kafka record of the batch, published once its transactions are served by the API
	rec  []byte
}

type subtree struct {
	mu       sync.RWMutex
	seq      uint64
	n        int // nodes, including the coinbase placeholder of a block's first subtree
	ids      []byte
	offs     []uint32 // n+1 offsets into body; node i = body[offs[i]:offs[i+1]]
	fees     []uint32
	body     []byte
	first    bool
	feeSum   uint64
	root     Hash
	coinbase []byte
	final    chan struct{} // closed once root is known and the subtree is served by hash
	indexed  chan struct{} // closed once every transaction of the subtree can be looked up
	files    chan struct{} // closed once the archive files exist
	height   uint32
}

type blockRec struct {
	Header  [80]byte
	Hash    Hash
	Height  uint32
	TxCount uint64
	Size    uint64
	Time    uint32
	Nonce   uint32
	Subs    int
}

type blockJob struct {
	height   uint32
	subs     []*subtree
	coinbase []byte
	cut      time.Time
	done     chan struct{} // closed when the block is persisted
}

type idxOp struct {
	del   bool
	seq   uint64
	start int
	ids   []byte
	then  func()
}

const idxShards = 256

type Sim struct {
	cfg Config

	in      chan *batch
	cutReq  chan chan *blockJob
	fill    []chan int // top-up requests, one channel per generator thread
	ctl     chan func()
	idxQ    chan idxOp
	evictQ  chan idxOp
	blockQ  chan *blockJob
	finSem  chan struct{}
	pool    sync.Pool // *batch
	stPool  chan *subtree
	nextSeq uint64

	// assembler-owned
	cur        *subtree
	pending    []*subtree
	height     uint32
	nextCB     []byte
	nextCBOuts []txOut
	cbExtra    uint64
	cutWait    chan *blockJob
	cutSince   time.Time
	lastFill   time.Time

	regMu  sync.RWMutex
	bySeq  map[uint64]*subtree
	byHash map[Hash]*subtree
	byBlk  map[uint32][]*subtree

	idx [idxShards]struct {
		sync.RWMutex
		m map[uint64]uint64
	}

	spMu    sync.RWMutex
	special map[Hash][2][]byte // txid -> {standard, extended}

	chMu     sync.RWMutex
	blocks   []blockRec // by height
	byBlock  map[Hash]uint32
	tip      atomic.Pointer[blockRec]
	persist  atomic.Uint32
	slowTill atomic.Int64 // unix nanos
	dipTill  atomic.Int64

	chains  []chainState
	rate    atomic.Uint64 // float64 bits, tx/s
	active  atomic.Int64  // active chains of the selected set
	setLo   atomic.Int64  // selected chain set [setLo, setHi)
	setHi   atomic.Int64
	tun     atomic.Pointer[Tunables]
	stopGen atomic.Bool
	reserve atomic.Uint64            // reserve of the selected set, satoshis per chain (see reserveFor)
	short   atomic.Pointer[shortage] // set when a generator thread runs short of chains during a run
	retLog  atomic.Bool              // the first retired chain of a run has been logged

	kafka Publisher
	ws    Announcer

	// counters
	nGen, nSubtrees, nBlocks, nBehind, nTopUp atomic.Uint64
	nRetired                                  atomic.Uint64
	nKafkaRec, nKafkaErr                      atomic.Uint64
	nPostReq, nPostTx, nPostMiss, nGetTx      atomic.Uint64
	nGetSubtree, nGetTxMiss, nPoll            atomic.Uint64
	postNanos, bytesOut                       atomic.Uint64
	dirs                                      sync.Map
	start                                     time.Time
}

// Publisher takes one serialised txmeta batch (key = first txid). Announcer pushes websocket messages.
type Publisher interface {
	Publish(key, value []byte, release func())
}
type Announcer interface {
	Announce(channel string, msg any)
}

func NewSim(cfg Config) *Sim {
	s := &Sim{cfg: cfg,
		in: make(chan *batch, 4096), cutReq: make(chan chan *blockJob, 4), ctl: make(chan func()),
		idxQ: make(chan idxOp, 8192), evictQ: make(chan idxOp, 1<<16), blockQ: make(chan *blockJob, 64), finSem: make(chan struct{}, 8),
		stPool: make(chan *subtree, 4096),
		bySeq:  map[uint64]*subtree{}, byHash: map[Hash]*subtree{}, byBlk: map[uint32][]*subtree{},
		special: map[Hash][2][]byte{}, byBlock: map[Hash]uint32{}, start: time.Now()}
	for i := range s.idx {
		s.idx[i].m = make(map[uint64]uint64, 1024)
	}
	s.fill = make([]chan int, max(1, cfg.Workers))
	for i := range s.fill {
		s.fill[i] = make(chan int, 4)
	}
	s.pool.New = func() any {
		return &batch{ids: make([]byte, 0, 1024*32), body: make([]byte, 0, 1024*chainTxLenD)}
	}
	g := blockRec{Header: genesisHeader, Hash: dsha(genesisHeader[:]), Height: 0, TxCount: 1, Size: 285,
		Time: 1296688602, Nonce: 2}
	s.blocks = []blockRec{g}
	s.byBlock[g.Hash] = 0
	s.tip.Store(&s.blocks[0])
	return s
}

// minReserveTxs is the smallest reserve of a chain, in transactions.
const minReserveTxs = 4096

// reserveFor returns the reserve of a set of n chains, in satoshis per chain: the last part of a chain's value, kept
// for the transactions that complete a subtree at a block cut (a top-up, shared out among the generator threads). A
// run spends a chain only down to its reserve; the chain is then retired and the next one of the thread's share takes
// its place. Top-ups, too, are taken from chains above their reserve while a thread has any; the reserves are used
// only once it has none, and by then the run is ending (see shortage). The reserves of the smallest thread's share
// cover three top-ups: one that may be in progress at that moment, and the two that closing the run can still ask for.
// cost is what one transaction takes from a chain of the set.
func reserveFor(n, workers, subtreeSize int, cost uint64) uint64 {
	workers = max(1, workers)
	share := max(1, n/workers)
	perThread := (subtreeSize + workers - 1) / workers
	txs := (3*perThread+share-1)/share + 1
	return uint64(max(minReserveTxs, txs)) * cost
}

// reserveOf returns the reserve of the chains of the set [lo, hi).
func (s *Sim) reserveOf(lo, hi int64) uint64 {
	return reserveFor(int(hi-lo), s.cfg.Workers, s.cfg.SubtreeSize, s.cfg.Mode.cost(uint32(lo)))
}

// setRange returns the chains [lo, hi) of set "A", "B", "C" or "D".
func (s *Sim) setRange(name string) (lo, hi int64, err error) {
	a, b, n := int64(s.cfg.Mode.A), int64(s.cfg.Mode.B), int64(len(s.chains))
	d := n // where set C ends and set D starts
	if s.cfg.Mode.HasD {
		d = int64(s.cfg.Mode.DFrom)
	}
	switch name {
	case "A":
		lo, hi = 0, a
	case "B":
		lo, hi = a, a+b
	case "C":
		lo, hi = a+b, d
	case "D":
		lo, hi = d, n
	default:
		return 0, 0, fmt.Errorf("set: A, B, C or D")
	}
	hi = min(hi, n)
	lo = min(lo, hi)
	if hi == lo {
		return 0, 0, fmt.Errorf("set %s has no chains", name)
	}
	if w := int64(s.cfg.Workers); hi-lo < w {
		return 0, 0, fmt.Errorf("set %s has %d chains, fewer than the %d generator threads: start the simulator with -workers %d or fewer", name, hi-lo, w, hi-lo)
	}
	return lo, hi, nil
}

// shortage says that a generator thread has fewer chains above their reserve than nine tenths of what the rate asks
// of it. A run ends when that happens, and no run starts on a set where its highest rate would meet it at once: with
// fewer chains each would carry more transactions per second than asked for, which is a different workload.
type shortage struct {
	thread, live, need int
}

// activeFor returns the number of chains of a set of n that a rate keeps in use.
func (s *Sim) activeFor(tps float64, n int64) int64 {
	if s.cfg.ChainsPerKtps > 0 {
		n = min(n, max(int64(tps/1000*s.cfg.ChainsPerKtps), int64(s.cfg.Workers)))
	}
	return n
}

// enough reports whether live chains are at least nine tenths of need (and at least one).
func enough(live, need int) bool { return live >= (max(1, need)*9+9)/10 }

// shortThread looks for a generator thread whose share of the set [lo, hi) has too few chains above their reserve
// for the rate tps. Call it while nothing is generated.
func (s *Sim) shortThread(lo, hi int64, tps float64) *shortage {
	w := int64(s.cfg.Workers)
	res := s.reserveOf(lo, hi)
	perThread := max(1, s.activeFor(tps, hi-lo)/w)
	for t := int64(0); t < w; t++ {
		a, b := lo+(hi-lo)*t/w, lo+(hi-lo)*(t+1)/w
		live := 0
		for i := a; i < b; i++ {
			if s.chains[i].value >= res {
				live++
			}
		}
		if need := int(min(perThread, b-a)); !enough(live, need) {
			return &shortage{int(t), live, need}
		}
	}
	return nil
}

// selectSet makes [lo, hi) the chain set that is generated on. Call it while nothing is generated.
func (s *Sim) selectSet(lo, hi int64) {
	s.setLo.Store(lo)
	s.setHi.Store(hi)
	s.reserve.Store(s.reserveOf(lo, hi))
}

func (s *Sim) setRate(tps float64) {
	s.rate.Store(math.Float64bits(tps))
	s.active.Store(s.activeFor(tps, s.setHi.Load()-s.setLo.Load()))
}

// targetRate is the rate asked for, before any post-block dip.
func (s *Sim) targetRate() float64 { return math.Float64frombits(s.rate.Load()) }

func (s *Sim) curRate() float64 {
	r := math.Float64frombits(s.rate.Load())
	if t := s.dipTill.Load(); t != 0 && time.Now().UnixNano() < t {
		r *= s.tun.Load().DipFrac
	}
	return r
}

// ---- subtrees -------------------------------------------------------------------------------------------------

func (s *Sim) newSubtree(first bool) *subtree {
	var st *subtree
	select {
	case st = <-s.stPool:
	default:
		c := s.cfg.SubtreeSize
		st = &subtree{ids: make([]byte, c*32), offs: make([]uint32, c+1), fees: make([]uint32, c),
			body: make([]byte, 0, c*chainTxLen)}
	}
	s.nextSeq++
	st.mu.Lock() // a reader may still hold a recycled subtree for a moment
	st.seq, st.n, st.first, st.feeSum, st.coinbase, st.height = s.nextSeq, 0, false, 0, nil, 0
	st.body = st.body[:0]
	st.offs[0] = 0
	st.final, st.files, st.indexed = make(chan struct{}), make(chan struct{}), make(chan struct{})
	st.mu.Unlock()
	if first {
		s.makeFirst(st)
	}
	s.regMu.Lock()
	s.bySeq[st.seq] = st
	s.regMu.Unlock()
	return st
}

func (s *Sim) makeFirst(st *subtree) {
	st.mu.Lock()
	st.first, st.n = true, 1
	for i := 0; i < 32; i++ {
		st.ids[i] = 0xff
	}
	st.offs[1], st.fees[0] = 0, 0
	st.mu.Unlock()
}

func (s *Sim) appendBatch(b *batch) {
	off, pos := 0, 0
	for pos < b.n {
		st := s.cur
		k := s.cfg.SubtreeSize - st.n
		if k > b.n-pos {
			k = b.n - pos
		}
		st.mu.Lock()
		copy(st.ids[st.n*32:], b.ids[pos*32:(pos+k)*32])
		base := uint32(len(st.body))
		if b.lens == nil {
			tl := b.tl
			st.body = append(st.body, b.body[off:off+k*tl]...)
			for i := 0; i < k; i++ {
				st.offs[st.n+i+1] = base + uint32((i+1)*tl)
				st.fees[st.n+i] = chainFee
			}
			st.feeSum += uint64(k) * chainFee
			off += k * tl
		} else {
			o := base
			for i := 0; i < k; i++ {
				l := b.lens[pos+i]
				st.body = append(st.body, b.body[off:off+int(l)]...)
				off += int(l)
				o += l
				st.offs[st.n+i+1] = o
				st.fees[st.n+i] = b.fees[pos+i]
				st.feeSum += uint64(b.fees[pos+i])
			}
		}
		start := st.n
		st.n += k
		st.mu.Unlock()
		op := idxOp{seq: st.seq, start: start, ids: st.ids[start*32 : st.n*32]}
		if pos == 0 && b.rec != nil && s.kafka != nil {
			// the txmeta record goes out behind the batch's index entries (a client that reads a txid from Kafka
			// can fetch its body at once, as from a node whose validator stored it first) and ahead of the
			// announcement of the subtree the batch completes; a batch that straddles two subtrees publishes with
			// its first part, microseconds before the rest is indexed
			key, rec := b.key, b.rec
			op.then = func() { s.kafka.Publish(key, rec, nil) }
		}
		pos += k
		s.idxQ <- op
		s.nGen.Add(uint64(k))
		if st.n == s.cfg.SubtreeSize {
			s.complete(st)
			s.cur = s.newSubtree(false)
			if s.cutWait != nil {
				s.tryCut() // a pending block closes at the subtree boundary; the rest of the batch opens the next one
			}
		}
	}
	if b.done != nil {
		close(b.done)
	} else {
		b.n, b.ids, b.body, b.key, b.rec = 0, b.ids[:0], b.body[:0], nil, nil
		s.pool.Put(b)
	}
}

func (s *Sim) complete(st *subtree) {
	if st.first {
		st.coinbase = s.nextCB
	}
	st.height = s.height + 1
	s.pending = append(s.pending, st)
	s.nSubtrees.Add(1)
	ix := st.indexed
	s.idxQ <- idxOp{seq: st.seq, then: func() { close(ix) }} // behind every index entry of this subtree
	s.finSem <- struct{}{}
	go func() {
		defer func() { <-s.finSem }()
		s.finalize(st)
	}()
}

func (s *Sim) finalize(st *subtree) {
	st.root = merkleRoot(st.ids[:st.n*32])
	<-st.indexed // announce a subtree only when all of its transactions can be served
	s.regMu.Lock()
	s.byHash[st.root] = st
	s.regMu.Unlock()
	close(st.final)
	if s.ws != nil {
		s.ws.Announce("subtree", map[string]any{"timestamp": time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
			"type": "subtree", "hash": st.root.String(), "base_url": "", "peer_id": "tnsim",
			"tx_count_in_assembly": 0, "client_name": "tnsim"})
	}
	if err := s.writeSubtreeFiles(st); err != nil {
		log.Fatalf("archive write failed: %v", err)
	}
	close(st.files)
}

func (s *Sim) mkdir(dir string) error {
	if _, ok := s.dirs.Load(dir); ok {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	s.dirs.Store(dir, true)
	return nil
}

func writeFileAtomic(path string, parts ...[]byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	for _, p := range parts {
		if _, err := f.Write(p); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (s *Sim) subtreePath(root Hash, ext string) string {
	h := root.String()
	return filepath.Join(s.cfg.DataDir, "subtreestore", h[:2], h+ext)
}

// serializeSubtree is go-subtree's Subtree.Serialize: root, fees, size, node count, nodes (hash, fee, size),
// conflicting-node count.
func serializeSubtree(st *subtree) []byte {
	buf := make([]byte, 0, 8+32+24+st.n*48+8)
	buf = append(buf, magicSubtree...)
	buf = append(buf, st.root[:]...)
	buf = binary.LittleEndian.AppendUint64(buf, st.feeSum)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(st.body)))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(st.n))
	for i := 0; i < st.n; i++ {
		buf = append(buf, st.ids[i*32:i*32+32]...)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(st.fees[i]))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(st.offs[i+1]-st.offs[i]))
	}
	return binary.LittleEndian.AppendUint64(buf, 0)
}

func (s *Sim) writeSubtreeFiles(st *subtree) error {
	if s.cfg.DataDir == "" {
		return nil
	}
	p := s.subtreePath(st.root, ".subtree")
	if err := s.mkdir(filepath.Dir(p)); err != nil {
		return err
	}
	if err := writeFileAtomic(p, serializeSubtree(st)); err != nil {
		return err
	}
	// subtreeData: the block persister's form, standard-format transactions in subtree order, the coinbase
	// itself in slot 0 of a block's first subtree.
	return writeFileAtomic(s.subtreePath(st.root, ".subtreeData"), []byte(magicSubtreeData), st.coinbase, st.body)
}

// ---- index ----------------------------------------------------------------------------------------------------

// The index has one writer for additions (in generation order) and one for evictions: an eviction only removes
// entries that still point at its own subtree, so the two never conflict, and the deletions of a whole block
// (millions) cannot delay the additions.
func (s *Sim) indexer(q chan idxOp) {
	for op := range q {
		for i := 0; i+32 <= len(op.ids); i += 32 {
			k := binary.LittleEndian.Uint64(op.ids[i:])
			sh := &s.idx[k&(idxShards-1)]
			v := op.seq<<24 | uint64(op.start+i/32)
			sh.Lock()
			if op.del {
				if cur, ok := sh.m[k]; ok && cur>>24 == op.seq {
					delete(sh.m, k)
				}
			} else {
				sh.m[k] = v
			}
			sh.Unlock()
		}
		if op.then != nil {
			op.then()
		}
	}
}

// lookup returns the standard-format body of a transaction still held in memory.
func (s *Sim) lookup(id []byte, dst []byte) ([]byte, bool) {
	k := binary.LittleEndian.Uint64(id)
	sh := &s.idx[k&(idxShards-1)]
	sh.RLock()
	v, ok := sh.m[k]
	sh.RUnlock()
	if !ok {
		return dst, false
	}
	s.regMu.RLock()
	st := s.bySeq[v>>24]
	s.regMu.RUnlock()
	if st == nil {
		return dst, false
	}
	i := int(v & 0xffffff)
	st.mu.RLock()
	defer st.mu.RUnlock()
	if st.seq != v>>24 || i >= st.n || string(st.ids[i*32:i*32+32]) != string(id[:32]) {
		return dst, false
	}
	return append(dst, st.body[st.offs[i]:st.offs[i+1]]...), true
}

func (s *Sim) evict(height uint32) {
	s.regMu.Lock()
	subs := s.byBlk[height]
	delete(s.byBlk, height)
	for _, st := range subs {
		delete(s.byHash, st.root)
		delete(s.bySeq, st.seq)
	}
	s.regMu.Unlock()
	for _, st := range subs {
		st := st
		s.evictQ <- idxOp{del: true, seq: st.seq, ids: st.ids[:st.n*32], then: func() {
			st.mu.Lock()
			st.seq, st.n, st.root = 0, 0, Hash{}
			st.mu.Unlock()
			if cap(st.ids) == s.cfg.SubtreeSize*32 {
				select {
				case s.stPool <- st:
				default:
				}
			}
		}}
	}
}

// ---- assembler ------------------------------------------------------------------------------------------------

func (s *Sim) coinbaseFor(height uint32, extraOuts []txOut) []byte {
	s.cbExtra++
	outs := append([]txOut{{value: 50_0000_0000, script: p2pkh(1<<62 | 1)}}, extraOuts...)
	return buildCoinbase(height, s.cbExtra, outs)
}

func (s *Sim) assembler() {
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case b := <-s.in:
			s.appendBatch(b)
		case f := <-s.ctl:
			f()
		case c := <-s.cutReq:
			if s.cutWait != nil {
				c <- nil // a cut is already pending
				continue
			}
			s.cutWait, s.cutSince, s.lastFill = c, time.Now(), time.Time{}
		case <-tick.C:
		}
		if s.cutWait != nil {
			s.tryCut()
		}
	}
}

// tryCut closes a block when its content is whole subtrees: every block is a run of complete subtrees whose
// first carries the coinbase placeholder, or one incomplete subtree, or nothing but the coinbase. A subtree in
// progress behind complete ones is given up to a second to fill, then topped up by the generator threads.
func (s *Sim) tryCut() {
	var subs []*subtree
	switch {
	case len(s.pending) == 0 && s.cur.n > 1:
		st := s.cur
		s.complete(st)
		s.cur = s.newSubtree(true)
		subs = s.pending
	case len(s.pending) == 0:
		// empty block; cur keeps its placeholder for the next one
	case s.cur.n == 0:
		s.makeFirst(s.cur)
		subs = s.pending
	default:
		// wait for the subtree in progress: a second, or one and a half fill times at the present rate (large
		// subtrees), at most 5 s; then top it up
		now := time.Now()
		wait := time.Second
		if r := s.curRate(); r > 0 {
			if w := time.Duration(1.5 * float64(s.cfg.SubtreeSize) / r * float64(time.Second)); w > wait {
				wait = w
			}
		}
		if wait > 5*time.Second {
			wait = 5 * time.Second
		}
		if now.Sub(s.cutSince) > wait && now.Sub(s.lastFill) > time.Second {
			s.lastFill = now
			need, w := s.cfg.SubtreeSize-s.cur.n, len(s.fill)
			for i, c := range s.fill { // shared out among the generator threads, so it goes round the whole set
				n := need / w
				if i < need%w {
					n++
				}
				if n > 0 {
					select {
					case c <- n:
					default:
					}
				}
			}
			s.nTopUp.Add(1)
		}
		return
	}
	s.pending = nil
	s.height++
	job := &blockJob{height: s.height, subs: subs, coinbase: s.nextCB, cut: time.Now(), done: make(chan struct{})}
	s.nextCB = s.coinbaseFor(s.height+1, nil)
	if t := s.tun.Load(); t.DipSecs > 0 {
		s.dipTill.Store(time.Now().Add(time.Duration(t.DipSecs * float64(time.Second))).UnixNano())
	}
	s.blockQ <- job
	s.cutWait <- job
	s.cutWait = nil
}

// do runs f in the assembler's goroutine (which owns the block-in-progress state) and waits for it.
func (s *Sim) do(f func()) {
	done := make(chan struct{})
	s.ctl <- func() { f(); close(done) }
	<-done
}

// Dirty reports whether anything waits for a block.
func (s *Sim) Dirty() (d bool) {
	s.do(func() { d = len(s.pending) > 0 || s.cur.n > 1 || (s.cur.n == 1 && !s.cur.first) })
	return
}

// Cut asks for a block and returns its job once the content is fixed (the header follows asynchronously).
func (s *Sim) Cut() *blockJob {
	for {
		c := make(chan *blockJob, 1)
		s.cutReq <- c
		if j := <-c; j != nil {
			return j
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// ---- blocks ---------------------------------------------------------------------------------------------------

func (s *Sim) blockBuilder() {
	for job := range s.blockQ {
		for _, st := range job.subs {
			<-st.final
		}
		cbid := dsha(job.coinbase)
		root := cbid
		var txCount, size uint64 = 1, 0
		if len(job.subs) > 0 {
			f := job.subs[0]
			ids0 := make([]byte, f.n*32)
			copy(ids0, f.ids[:f.n*32])
			copy(ids0, cbid[:])
			root = merkleRoot(ids0)
			if len(job.subs) > 1 {
				roots := make([]byte, 0, len(job.subs)*32)
				roots = append(roots, root[:]...)
				for _, st := range job.subs[1:] {
					roots = append(roots, st.root[:]...)
				}
				root = merkleRoot(roots)
			}
			txCount = 0
			for _, st := range job.subs {
				txCount += uint64(st.n)
				size += uint64(len(st.body))
			}
		}
		size += 80 + uint64(varIntLen(txCount)) + uint64(len(job.coinbase))

		prev := s.tip.Load()
		var hdr [80]byte
		binary.LittleEndian.PutUint32(hdr[0:], 0x20000000)
		copy(hdr[4:], prev.Hash[:])
		copy(hdr[36:], root[:])
		ts := uint32(time.Now().Unix())
		if ts <= prev.Time {
			ts = prev.Time + 1
		}
		binary.LittleEndian.PutUint32(hdr[68:], ts)
		binary.LittleEndian.PutUint32(hdr[72:], regtestBits)
		var nonce uint32
		var bh Hash
		for {
			binary.LittleEndian.PutUint32(hdr[76:], nonce)
			bh = dsha(hdr[:])
			if bh[31] < 0x7f { // below the regtest limit 7fffff00…
				break
			}
			nonce++
		}
		rec := blockRec{Header: hdr, Hash: bh, Height: job.height, TxCount: txCount, Size: size, Time: ts,
			Nonce: nonce, Subs: len(job.subs)}

		blk := make([]byte, 0, 256+len(job.subs)*32+len(job.coinbase))
		blk = append(blk, magicBlock...)
		blk = append(blk, hdr[:]...)
		blk = putVarInt(blk, txCount)
		blk = putVarInt(blk, size)
		blk = putVarInt(blk, uint64(len(job.subs)))
		for _, st := range job.subs {
			blk = append(blk, st.root[:]...)
		}
		blk = append(blk, job.coinbase...)
		blk = putVarInt(blk, uint64(job.height))
		blk = putVarInt(blk, 0)

		s.regMu.Lock()
		s.byBlk[job.height] = job.subs
		s.regMu.Unlock()
		s.spMu.Lock()
		s.special[cbid] = [2][]byte{job.coinbase, job.coinbase}
		s.spMu.Unlock()

		s.chMu.Lock()
		s.blocks = append(s.blocks, rec)
		s.byBlock[bh] = job.height
		s.tip.Store(&s.blocks[len(s.blocks)-1])
		s.chMu.Unlock()
		if t := s.tun.Load(); t.SlowSecs > 0 {
			s.slowTill.Store(time.Now().Add(time.Duration(t.SlowSecs * float64(time.Second))).UnixNano())
		}
		s.nBlocks.Add(1)
		if s.ws != nil {
			s.ws.Announce("block", map[string]any{"timestamp": time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
				"type": "block", "hash": bh.String(), "previousblockhash": prev.Hash.String(), "height": job.height,
				"tx_count": txCount, "size_in_bytes": size, "miner": s.cfg.MinerTag, "peer_id": "tnsim",
				"tx_count_in_assembly": 0, "client_name": "tnsim"})
		}
		headerAt := time.Now()

		// archive: subtree files are written as subtrees complete; the .block file goes last, then the
		// persisted height rises after the modelled delay.
		go func(job *blockJob, rec blockRec, blk []byte) {
			for _, st := range job.subs {
				<-st.files
			}
			if s.cfg.DataDir != "" {
				h := rec.Hash.String()
				p := filepath.Join(s.cfg.DataDir, "blockstore", h[62:], h+".block")
				if err := s.mkdir(filepath.Dir(p)); err != nil {
					log.Fatalf("archive: %v", err)
				}
				if err := writeFileAtomic(p, blk); err != nil {
					log.Fatalf("archive: %v", err)
				}
				sum := sha256.Sum256(blk)
				_ = os.WriteFile(p+".sha256", []byte(hex.EncodeToString(sum[:])+"  "+h+".block\n"), 0o644)
			}
			tn := s.tun.Load()
			delay := tn.PersistBase + time.Duration(float64(tn.PersistPerM)*float64(rec.TxCount)/1e6)
			if d := time.Until(headerAt.Add(delay)); d > 0 {
				time.Sleep(d)
			}
			for s.persist.Load() != rec.Height-1 { // keep the persisted height in block order
				time.Sleep(5 * time.Millisecond)
			}
			s.persist.Store(rec.Height)
			log.Printf("block %d %s: %d txs in %d subtrees, %.1f MB, header +%.2fs, persisted +%.2fs", rec.Height,
				rec.Hash.String()[:16], rec.TxCount, rec.Subs, float64(rec.Size)/1e6,
				headerAt.Sub(job.cut).Seconds(), time.Since(job.cut).Seconds())
			if k := s.cfg.KeepBlocks; int(rec.Height) > k {
				s.evict(rec.Height - uint32(k))
			}
			close(job.done)
		}(job, rec, blk)
	}
}

func (s *Sim) header(height uint32) (blockRec, bool) {
	s.chMu.RLock()
	defer s.chMu.RUnlock()
	if int(height) >= len(s.blocks) {
		return blockRec{}, false
	}
	return s.blocks[height], true
}

func (s *Sim) heightOf(h Hash) (uint32, bool) {
	s.chMu.RLock()
	defer s.chMu.RUnlock()
	v, ok := s.byBlock[h]
	return v, ok
}

// ---- funding --------------------------------------------------------------------------------------------------

// submit hands transactions with explicit lengths to the assembler and publishes their txmeta records.
func (s *Sim) submit(txs [][]byte, fees []uint32, parents []Hash, vouts []uint32) {
	b := &batch{done: make(chan struct{})}
	rec := binary.LittleEndian.AppendUint32(nil, uint32(len(txs)))
	for i, t := range txs {
		id := dsha(t)
		b.ids = append(b.ids, id[:]...)
		b.body = append(b.body, t...)
		b.lens = append(b.lens, uint32(len(t)))
		b.fees = append(b.fees, fees[i])
		rec = appendTxMetaEntry(rec, id, uint64(fees[i]), uint64(len(t)), parents[i], vouts[i])
	}
	b.n = len(txs)
	b.key, b.rec = append([]byte(nil), b.ids[:32]...), rec
	s.in <- b
	<-b.done
}

// fund gives chains [from, to) their first output: a coinbase output feeds one fan-out transaction whose
// outputs feed fan-outs of up to 2,000 chain outputs each. Two blocks are cut (coinbase, then the fan-outs); more when
// the fan-outs do not fit one subtree.
func (s *Sim) fund(from, to int) {
	const group = 2000
	rng := wyrand(uint64(from)*7919 + 12345)
	nGroups := (to - from + group - 1) / group
	midScript := func(i int) []byte { return p2pkh(1<<61 | uint64(from+i)) }
	type grp struct {
		outs  []txOut
		value uint64
		fee   uint32
	}
	groups := make([]grp, nGroups)
	var total uint64
	for g := range groups {
		lo, hi := from+g*group, from+(g+1)*group
		if hi > to {
			hi = to
		}
		for c := lo; c < hi; c++ {
			groups[g].outs = append(groups[g].outs, txOut{s.cfg.ChainValue, p2pkh(s.cfg.Mode.key(uint32(c), 0))})
		}
		groups[g].fee = uint32((160+34*(hi-lo))*110/1000 + 1)
		groups[g].value = uint64(hi-lo)*s.cfg.ChainValue + uint64(groups[g].fee)
		total += groups[g].value
	}
	fee0 := uint32((160+34*nGroups)*110/1000 + 1)
	fundScript := p2pkh(1<<62 | 2)

	// block A: coinbase with the funding output. Replacing the next coinbase is safe only while no subtree of
	// the block in progress has completed, which holds here: funding runs before the load starts.
	var cb []byte
	s.do(func() {
		if len(s.pending) != 0 || s.cur.n > 1 {
			log.Fatalf("fund: block in progress is not empty")
		}
		s.nextCB = s.coinbaseFor(s.height+1, []txOut{{total + uint64(fee0), fundScript}})
		cb = s.nextCB
	})
	<-s.Cut().done

	mids := make([]txOut, nGroups)
	for g := range groups {
		mids[g] = txOut{groups[g].value, midScript(g)}
	}
	t0, t0ef := buildTx(dsha(cb), 1, total+uint64(fee0), fundScript, mids, &rng)
	t0id := dsha(t0)
	txs, fees, parents, vouts := [][]byte{t0}, []uint32{fee0}, []Hash{dsha(cb)}, []uint32{1}
	s.spMu.Lock()
	s.special[t0id] = [2][]byte{t0, t0ef}
	for g := range groups {
		t1, t1ef := buildTx(t0id, uint32(g), groups[g].value, midScript(g), groups[g].outs, &rng)
		id := dsha(t1)
		s.special[id] = [2][]byte{t1, t1ef}
		txs, fees, parents, vouts = append(txs, t1), append(fees, groups[g].fee), append(parents, t0id), append(vouts, uint32(g))
		lo := from + g*group
		for i := range groups[g].outs {
			s.chains[lo+i] = chainState{prev: id, value: s.cfg.ChainValue, n: 1, vout: uint32(i)}
		}
	}
	s.spMu.Unlock()
	// a block per portion that fits one subtree beside the coinbase: no top-up is needed, which the generator
	// threads could not deliver yet
	for part := max(1, s.cfg.SubtreeSize-1); len(txs) > 0; {
		k := min(part, len(txs))
		s.submit(txs[:k], fees[:k], parents[:k], vouts[:k])
		<-s.Cut().done
		txs, fees, parents, vouts = txs[k:], fees[k:], parents[k:], vouts[k:]
	}
	log.Printf("funded chains %d..%d: %d fan-out transactions, height %d", from, to-1, nGroups+1, s.tip.Load().Height)
}

// ---- workers --------------------------------------------------------------------------------------------------

func (s *Sim) worker(w int) {
	rng := wyrand(uint64(w+1)*0x9e3779b97f4a7c15 + uint64(time.Now().UnixNano()))
	W := s.cfg.Workers
	var (
		lo, hi   int      // the worker's share of the selected set
		res      uint64   // the reserve of the set's chains
		cost     uint64   // what one transaction takes from a chain of the set
		tl       int      // the length of the set's transactions
		synced   bool     // lo, hi, res and live belong to the selected set
		live     []uint32 // the chains of the share that are above their reserve, in order; the first ones are in use
		cursor   int      // the next chain of the ones in use, live[:act]
		fillNext int      // the next chain of a top-up, over all of live
		resNext  int      // the next chain of a top-up from the reserves, over the whole share
	)
	next := time.Now()
	// sync brings the share and its live chains up to date with the selected set (which changes only between runs).
	sync := func() {
		sl, sh := int(s.setLo.Load()), int(s.setHi.Load())
		l, h, r := sl+(sh-sl)*w/W, sl+(sh-sl)*(w+1)/W, s.reserve.Load()
		if synced && l == lo && h == hi && r == res {
			return
		}
		lo, hi, res, synced = l, h, r, true
		cost, tl = s.cfg.Mode.cost(uint32(lo)), s.cfg.Mode.txLen(uint32(lo))
		live = live[:0]
		for id := lo; id < hi; id++ {
			if s.chains[id].value >= res {
				live = append(live, uint32(id))
			}
		}
		cursor, fillNext, resNext = 0, 0, 0
	}
	// retire takes a chain that is down to its reserve out of use: the next one of the share moves up.
	retire := func(i int) {
		id := live[i]
		live = append(live[:i], live[i+1:]...)
		s.nRetired.Add(1)
		if s.retLog.CompareAndSwap(false, true) {
			log.Printf("chain %d is down to its reserve of %d satoshis and is retired; the next chains of the set take over (further ones are counted in chains_retired)", id, res)
		}
	}
	// gen makes n transactions on the chains in use: the first live chains of the share, as many as the rate asks
	// for. A top-up (spread) goes round all live chains of the share instead, so that the transactions completing a
	// subtree at a block cut do not all land on the few chains in use at a low rate; when the share has no live chain
	// left it is taken from the reserves.
	gen := func(n int, spread bool) {
		for n > 0 {
			k := n
			if k > 1024 {
				k = 1024
			}
			n -= k
			b := s.pool.Get().(*batch)
			b.n = k
			b.ids = b.ids[:k*32]
			sync()
			b.tl = tl
			b.body = b.body[:k*tl]
			rec := make([]byte, 4, 4+k*(37+txMetaLen))
			binary.LittleEndian.PutUint32(rec, uint32(k))
			want := min(max(1, int(s.active.Load())/W), hi-lo) // chains this thread has in use at the present rate
			if !spread && !enough(len(live), want) {
				s.short.CompareAndSwap(nil, &shortage{w, len(live), want})
			}
			made := 0
			for made < k {
				at, id := -1, uint32(0) // at: the chain's place in live, or -1 for one taken from the reserves
				switch {
				case !spread:
					act := min(want, len(live))
					if act == 0 {
						break
					}
					if cursor >= act {
						cursor = 0
					}
					at = cursor
				case len(live) > 0:
					if fillNext >= len(live) {
						fillNext = 0
					}
					at = fillNext
				default:
					for tries := 0; tries < hi-lo && at != -2; tries++ { // the next chain that can still pay a fee
						if resNext >= hi-lo {
							resNext = 0
						}
						if id = uint32(lo + resNext); s.chains[id].value > cost {
							at = -2
						}
						resNext++
					}
				}
				if at == -1 {
					break // nothing left in reach
				}
				if at >= 0 {
					id = live[at]
				}
				c := &s.chains[id]
				parent, vout := c.prev, c.vout
				h := buildChainTx(b.body[made*tl:(made+1)*tl], id, c, s.cfg.Mode, &rng)
				copy(b.ids[made*32:], h[:])
				rec = appendTxMetaEntry(rec, h, chainFee, uint64(tl), parent, vout)
				made++
				switch {
				case at < 0:
				case c.value < res:
					retire(at)
				case spread:
					fillNext++
				default:
					cursor++
				}
			}
			if made < k { // every chain in reach is down to its reserve (a top-up: has nothing left)
				if spread {
					// a subtree cannot be completed, so no further block can be cut: there is nothing to continue
					log.Fatalf("chains %d..%d have no value left (each got -chain-value at funding and pays %d satoshis per transaction): start a new chain", lo, hi-1, cost)
				}
				n = 0
				if made == 0 {
					s.pool.Put(b)
					return
				}
				b.n, b.ids, b.body = made, b.ids[:made*32], b.body[:made*tl]
				binary.LittleEndian.PutUint32(rec, uint32(made))
			}
			b.key = append(make([]byte, 0, 32), b.ids[:32]...)
			b.rec = rec
			s.in <- b
		}
	}
	idle := time.NewTimer(time.Hour)
	for {
		fillC := s.fill[w]
		perW := s.curRate() / float64(W)
		if s.stopGen.Load() {
			perW = 0
		}
		if perW <= 0 {
			idle.Reset(20 * time.Millisecond)
			select {
			case n := <-fillC:
				gen(n, true)
			case <-idle.C:
			}
			next = time.Now()
			continue
		}
		bs := int(perW / 50)
		if bs < 8 {
			bs = 8
		}
		if bs > 1024 {
			bs = 1024
		}
		now := time.Now()
		if d := next.Sub(now); d > 0 {
			idle.Reset(d)
			select {
			case n := <-fillC:
				gen(n, true)
			case <-idle.C:
			}
		} else if d < -time.Second {
			s.nBehind.Add(1)
			next = now
		} else {
			select {
			case n := <-fillC:
				gen(n, true)
			default:
			}
		}
		gen(bs, false)
		next = next.Add(time.Duration(float64(bs) / perW * float64(time.Second)))
	}
}

// genesisBlockFile is the regtest genesis block as a Teranode block persister writes it (blockstore/06/0f91…2206.block,
// copied from the real bench node): an indexer with an empty database reads block 0 from the archive.
const genesisBlockFile = "422d312e302020200100000000000000000000000000000000000000000000000000000000000000000000003ba3edfd7a7b12b27ac72c3e67768f617fc81bc3888a51323a9fb8aa4b1e5e4adae5494dffff7f200200000001fd1d010001000000010000000000000000000000000000000000000000000000000000000000000000ffffffff4d04ffff001d0104455468652054696d65732030332f4a616e2f32303039204368616e63656c6c6f72206f6e206272696e6b206f66207365636f6e64206261696c6f757420666f722062616e6b73ffffffff0100f2052a01000000434104678afdb0fe5548271967f1a67130b7105cd6a828e03909a67962e0ea1f61deb649f6bc3f4cef38c4f35504e51ec112de5c384df7ba0b8d578a4c702b6bf11d5fac000000000000"

func (s *Sim) writeGenesis() {
	if s.cfg.DataDir == "" {
		return
	}
	g := s.blocks[0].Hash.String()
	p := filepath.Join(s.cfg.DataDir, "blockstore", g[62:], g+".block")
	if _, err := os.Stat(p); err == nil {
		return
	}
	blk, _ := hex.DecodeString(genesisBlockFile)
	if err := s.mkdir(filepath.Dir(p)); err != nil {
		log.Fatalf("archive: %v", err)
	}
	if err := writeFileAtomic(p, blk); err != nil {
		log.Fatalf("archive: %v", err)
	}
	sum := sha256.Sum256(blk)
	_ = os.WriteFile(p+".sha256", []byte(hex.EncodeToString(sum[:])+"  "+g+".block\n"), 0o644)
}

// Run starts the pipeline. kafka and ws may be nil.
func (s *Sim) Run() {
	s.writeGenesis()
	s.cur = s.newSubtree(true)
	s.nextCB = s.coinbaseFor(s.height+1, nil)
	if s.tun.Load() == nil {
		s.tun.Store(&Tunables{})
	}
	go s.indexer(s.idxQ)
	go s.indexer(s.evictQ)
	go s.assembler()
	go s.blockBuilder()
}

func (s *Sim) StartWorkers() {
	for w := 0; w < s.cfg.Workers; w++ {
		go s.worker(w)
	}
}

func (s *Sim) Stats() map[string]any {
	t := s.tip.Load()
	return map[string]any{
		"uptime_s": time.Since(s.start).Seconds(), "rate_target": math.Float64frombits(s.rate.Load()),
		"active_chains": s.active.Load(), "generated": s.nGen.Load(), "subtrees": s.nSubtrees.Load(),
		"blocks": s.nBlocks.Load(), "height": t.Height, "persisted": s.persist.Load(), "behind": s.nBehind.Load(),
		"topups": s.nTopUp.Load(), "chains_retired": s.nRetired.Load(), "kafka_records": s.nKafkaRec.Load(), "kafka_errors": s.nKafkaErr.Load(),
		"post_requests": s.nPostReq.Load(), "post_txs": s.nPostTx.Load(), "post_missing": s.nPostMiss.Load(),
		"post_seconds": float64(s.postNanos.Load()) / 1e9, "get_tx": s.nGetTx.Load(), "get_tx_missing": s.nGetTxMiss.Load(),
		"get_subtree": s.nGetSubtree.Load(), "polls": s.nPoll.Load(), "bytes_out": s.bytesOut.Load(),
		"queue_in": len(s.in), "queue_index": len(s.idxQ),
	}
}

func (s *Sim) String() string {
	t := s.tip.Load()
	return fmt.Sprintf("height %d persisted %d generated %d", t.Height, s.persist.Load(), s.nGen.Load())
}
