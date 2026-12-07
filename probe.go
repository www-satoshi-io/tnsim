package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"github.com/twmb/franz-go/pkg/kgo"
)

// probe is a stand-in for an indexer's intake, used to check a node (simulated or real) end to end without an
// indexer: it counts txmeta ADDs from Kafka, follows subtree announcements on the websocket, fetches every
// announced subtree's transactions with POST subtree/:hash/txs and re-hashes them, follows the headers, and
// reads each persisted block from the archive and checks its merkle root over every transaction.

type probe struct {
	asset, archive string
	hc             *http.Client
	chunk, conc    int
	fetch          bool

	kAdds, kRecs, kBytes     atomic.Uint64
	kBad                     atomic.Uint64
	wsSubtrees               atomic.Uint64
	fTxs, fBytes, fBad, fErr atomic.Uint64
	fEF                      atomic.Uint64
	fNanos, fReqs            atomic.Uint64
	bTxs, bBlocks, bBad      atomic.Uint64
	sem                      chan struct{}
}

func (p *probe) get(path string) ([]byte, int, error) {
	r, err := p.hc.Get(p.asset + path)
	if err != nil {
		return nil, 0, err
	}
	defer r.Body.Close()
	b, err := io.ReadAll(r.Body)
	return b, r.StatusCode, err
}

func (p *probe) kafka(ctx context.Context, brokers, topic string) {
	cl, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()), kgo.FetchMaxBytes(64<<20), kgo.FetchMaxPartitionBytes(8<<20))
	if err != nil {
		log.Fatalf("kafka: %v", err)
	}
	defer cl.Close()
	for ctx.Err() == nil {
		fs := cl.PollFetches(ctx)
		fs.EachRecord(func(r *kgo.Record) {
			v := r.Value
			p.kRecs.Add(1)
			p.kBytes.Add(uint64(len(v)))
			if len(v) >= 8 && v[0] == 0xff && v[1] == 2 { // v2 batch
				p.kAdds.Add(uint64(binary.LittleEndian.Uint32(v[4:])))
			} else if len(v) >= 4 {
				// v1 batch: count, then per entry hash, action, content length, content
				n, o := binary.LittleEndian.Uint32(v), 4
				for i := uint32(0); i < n && o+37 <= len(v); i++ {
					o += 37 + int(binary.LittleEndian.Uint32(v[o+33:]))
				}
				if o != len(v) {
					if p.kBad.Add(1) <= 5 {
						log.Printf("BAD kafka record: partition %d offset %d, %d bytes, count field %d, key %x, head %x", r.Partition, r.Offset, len(v), n, r.Key, v[:min(len(v), 48)])
					}
					return
				}
				p.kAdds.Add(uint64(n))
			}
		})
	}
}

func (p *probe) websocket(ctx context.Context) {
	u, err := url.Parse(p.asset)
	if err != nil || u.Host == "" {
		log.Fatalf("-asset %q: want a URL like http://127.0.0.1:8090", p.asset)
	}
	scheme := "ws"
	if u.Scheme == "https" {
		scheme = "wss"
	}
	wsURL := scheme + "://" + u.Host + "/connection/websocket"
	for ctx.Err() == nil {
		c, _, err := websocket.DefaultDialer.Dial(wsURL, http.Header{"Origin": {p.asset}})
		if err != nil {
			log.Printf("websocket: %v", err)
			time.Sleep(time.Second)
			continue
		}
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"id":1,"connect":{}}`))
		for ctx.Err() == nil {
			_, msg, err := c.ReadMessage()
			if err != nil {
				log.Printf("websocket read: %v", err)
				break
			}
			for _, line := range bytes.Split(msg, []byte("\n")) {
				line = bytes.TrimSpace(line)
				if len(line) == 0 {
					continue
				}
				if string(line) == "{}" {
					_ = c.WriteMessage(websocket.TextMessage, []byte("{}"))
					continue
				}
				var m struct {
					Push struct {
						Channel string `json:"channel"`
						Pub     struct {
							Data struct {
								Hash string `json:"hash"`
							} `json:"data"`
						} `json:"pub"`
					} `json:"push"`
				}
				if json.Unmarshal(line, &m) == nil && m.Push.Channel == "subtree" && len(m.Push.Pub.Data.Hash) == 64 {
					p.wsSubtrees.Add(1)
					if p.fetch {
						go p.fetchSubtree(m.Push.Pub.Data.Hash)
					}
				}
			}
		}
		c.Close()
	}
}

func (p *probe) fetchSubtree(hash string) {
	ids, code, err := p.get("/api/v1/subtree/" + hash)
	if err != nil || code != 200 || len(ids)%32 != 0 {
		p.fErr.Add(1)
		return
	}
	var wg sync.WaitGroup
	for o := 0; o < len(ids); o += p.chunk * 32 {
		e := o + p.chunk*32
		if e > len(ids) {
			e = len(ids)
		}
		part := ids[o:e]
		if o == 0 && bytes.Equal(part[:32], bytes.Repeat([]byte{0xff}, 32)) {
			part = part[32:] // coinbase placeholder
		}
		if len(part) == 0 {
			continue
		}
		wg.Add(1)
		p.sem <- struct{}{}
		go func() {
			defer func() { <-p.sem; wg.Done() }()
			t0 := time.Now()
			r, err := p.hc.Post(p.asset+"/api/v1/subtree/"+hash+"/txs", "application/octet-stream", bytes.NewReader(part))
			if err != nil {
				p.fErr.Add(1)
				return
			}
			body, err := io.ReadAll(r.Body)
			r.Body.Close()
			p.fNanos.Add(uint64(time.Since(t0)))
			p.fReqs.Add(1)
			if err != nil || r.StatusCode != 200 {
				p.fErr.Add(1)
				return
			}
			p.fBytes.Add(uint64(len(body)))
			o := 0
			var scratch [4096]byte
			for i := 0; i < len(part); i += 32 {
				std, l := efToStd(body[o:], scratch[:])
				if l == 0 || dsha(std) != Hash(part[i:i+32]) {
					p.fBad.Add(1)
					return
				}
				if len(std) != l {
					p.fEF.Add(1)
				}
				o += l
				p.fTxs.Add(1)
			}
			if o != len(body) {
				p.fBad.Add(1)
			}
		}()
	}
	wg.Wait()
}

// blocks follows the tip and the persisted height once a second and verifies each persisted block from the
// archive directory.
func (p *probe) blocks(ctx context.Context) {
	var tipHash string
	var done uint32
	first := true
	for ctx.Err() == nil {
		time.Sleep(time.Second)
		b, code, err := p.get("/api/v1/bestblockheader/json")
		if err != nil || code != 200 {
			continue
		}
		var best struct {
			Hash   string `json:"hash"`
			Height uint32 `json:"height"`
		}
		_ = json.Unmarshal(b, &best)
		b, _, _ = p.get("/api/v1/service/heights")
		var hts struct {
			Persisted uint32 `json:"block_persister_height"`
		}
		_ = json.Unmarshal(b, &hts)
		if first {
			first, tipHash, done = false, best.Hash, best.Height
			log.Printf("probe starts at height %d (persisted %d)", best.Height, hts.Persisted)
			continue
		}
		if hts.Persisted <= done || p.archive == "" {
			continue
		}
		hdrs, code, err := p.get(fmt.Sprintf("/api/v1/headers_from_common_ancestor/%s?block_locator_hashes=%s&n=%d", best.Hash, tipHash, hts.Persisted-done+1))
		if err != nil || code != 200 || len(hdrs)%80 != 0 || len(hdrs) < 160 {
			log.Printf("headers_from_common_ancestor: code %d len %d err %v", code, len(hdrs), err)
			continue
		}
		prev := dsha(hdrs[:80])
		if prev.String() != tipHash {
			log.Printf("BAD: first header is not the common ancestor")
			p.bBad.Add(1)
		}
		for o := 80; o+80 <= len(hdrs) && done < hts.Persisted; o += 80 {
			h := hdrs[o : o+80]
			if !bytes.Equal(h[4:36], prev[:]) {
				log.Printf("BAD: header at height %d does not link", done+1)
				p.bBad.Add(1)
			}
			prev = dsha(h)
			if prev[31] >= 0x80 {
				log.Printf("BAD: header at height %d has no proof of work", done+1)
				p.bBad.Add(1)
			}
			t0 := time.Now()
			n, bytesRead, err := p.verifyBlock(prev, h)
			if err != nil {
				log.Printf("BAD block %d %s: %v", done+1, prev, err)
				p.bBad.Add(1)
			} else {
				d := time.Since(t0).Seconds()
				log.Printf("block %d verified from the archive: %d txs, %.0f MB in %.2f s (%.0f MB/s, %.2f M tx/s)", done+1, n,
					float64(bytesRead)/1e6, d, float64(bytesRead)/1e6/d, float64(n)/1e6/d)
			}
			p.bBlocks.Add(1)
			p.bTxs.Add(n)
			done++
			tipHash = prev.String()
		}
	}
}

func (p *probe) verifyBlock(hash Hash, header []byte) (uint64, uint64, error) {
	hs := hash.String()
	raw, err := os.ReadFile(filepath.Join(p.archive, "blockstore", hs[62:], hs+".block"))
	if err != nil {
		return 0, 0, err
	}
	blk, err := parseBlockFile(raw)
	if err != nil {
		return 0, 0, err
	}
	if !bytes.Equal(blk.header[:], header) {
		return 0, 0, fmt.Errorf("header in the .block file differs from the chain's")
	}
	cb := dsha(blk.coinbase)
	if len(blk.subtrees) == 0 {
		if !bytes.Equal(cb[:], header[36:68]) || blk.txCount != 1 {
			return 0, 0, fmt.Errorf("empty block: merkle root is not the coinbase txid")
		}
		return 1, uint64(len(raw)), nil
	}
	roots := make([]Hash, len(blk.subtrees))
	counts := make([]uint64, len(blk.subtrees))
	var total atomic.Uint64
	var wg sync.WaitGroup
	var firstErr atomic.Value
	sem := make(chan struct{}, 16)
	for i, st := range blk.subtrees {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, st Hash) {
			defer func() { <-sem; wg.Done() }()
			ss := st.String()
			data, err := os.ReadFile(filepath.Join(p.archive, "subtreestore", ss[:2], ss+".subtreeData"))
			if err != nil {
				firstErr.CompareAndSwap(nil, err)
				return
			}
			total.Add(uint64(len(data)))
			ids, _, err := subtreeDataTxids(data)
			if err != nil {
				firstErr.CompareAndSwap(nil, err)
				return
			}
			if len(ids) == 0 {
				firstErr.CompareAndSwap(nil, fmt.Errorf("subtree %s: no transactions in its .subtreeData file", ss))
				return
			}
			if i == 0 && !bytes.Equal(ids[:32], cb[:]) {
				firstErr.CompareAndSwap(nil, fmt.Errorf("slot 0 of the first subtree is not the coinbase"))
				return
			}
			roots[i], counts[i] = merkleRoot(ids), uint64(len(ids)/32)
			if i > 0 && roots[i] != st {
				firstErr.CompareAndSwap(nil, fmt.Errorf("subtree %s: transactions do not hash to its name", ss))
			}
		}(i, st)
	}
	wg.Wait()
	if e := firstErr.Load(); e != nil {
		return 0, 0, e.(error)
	}
	var n uint64
	flat := make([]byte, 0, len(roots)*32)
	for i := range roots {
		flat = append(flat, roots[i][:]...)
		n += counts[i]
	}
	mr := merkleRoot(flat)
	if !bytes.Equal(mr[:], header[36:68]) {
		return 0, 0, fmt.Errorf("merkle root over every transaction differs from the header")
	}
	if n != blk.txCount {
		return 0, 0, fmt.Errorf("transaction count %d, block says %d", n, blk.txCount)
	}
	return n, total.Load() + uint64(len(raw)), nil
}

func probeMain(args []string) int {
	fs := flag.NewFlagSet("probe", flag.ExitOnError)
	p := &probe{}
	fs.StringVar(&p.asset, "asset", "http://127.0.0.1:8090", "asset root URL")
	brokers := fs.String("kafka", "", "Kafka brokers (empty: skip)")
	topic := fs.String("kafka-topic", "txmeta", "topic")
	fs.StringVar(&p.archive, "archive", "", "archive root as mounted here (empty: skip block verification)")
	fs.IntVar(&p.chunk, "chunk", 8192, "txids per POST")
	fs.IntVar(&p.conc, "conc", 32, "concurrent POSTs")
	fs.BoolVar(&p.fetch, "fetch", true, "fetch and re-hash every announced subtree's transactions")
	secs := fs.Int("secs", 0, "stop after this many seconds (0: run until killed)")
	_ = fs.Parse(args)
	log.SetFlags(log.Ltime | log.LUTC)
	p.hc = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: p.conc * 2, MaxConnsPerHost: 0}, Timeout: 120 * time.Second}
	p.sem = make(chan struct{}, p.conc)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if *brokers != "" {
		go p.kafka(ctx, *brokers, *topic)
	}
	go p.websocket(ctx)
	go p.blocks(ctx)
	var lk, lf, lb, lq, ln uint64
	t0 := time.Now()
	// SIGINT or SIGTERM ends the probe like -secs does: with the summary line and its exit code
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for stop := false; !stop; {
		select {
		case <-sig:
			stop = true
			continue
		case <-tick.C:
		}
		k, f, b, q, n := p.kAdds.Load(), p.fTxs.Load(), p.fBytes.Load(), p.fReqs.Load(), p.fNanos.Load()
		var ms float64
		if q > lq {
			ms = float64(n-ln) / float64(q-lq) / 1e6
		}
		log.Printf("kafka %.0f adds/s | fetched+verified %.0f tx/s, %.1f MB/s, %.0f ms per POST | subtrees %d | blocks verified %d (%d txs) | bad %d, errors %d",
			float64(k-lk)/5, float64(f-lf)/5, float64(b-lb)/5e6, ms, p.wsSubtrees.Load(), p.bBlocks.Load(), p.bTxs.Load(),
			p.fBad.Load()+p.bBad.Load()+p.kBad.Load(), p.fErr.Load())
		lk, lf, lb, lq, ln = k, f, b, q, n
		if *secs > 0 && time.Since(t0) > time.Duration(*secs)*time.Second {
			stop = true
		}
	}
	fmt.Printf("extended-format bodies: %d\n", p.fEF.Load())
	fmt.Printf("SUMMARY kafka_adds=%d fetched_verified=%d subtrees=%d blocks=%d block_txs=%d bad=%d errors=%d\n", p.kAdds.Load(),
		p.fTxs.Load(), p.wsSubtrees.Load(), p.bBlocks.Load(), p.bTxs.Load(), p.fBad.Load()+p.bBad.Load()+p.kBad.Load(), p.fErr.Load())
	if p.fBad.Load()+p.bBad.Load()+p.kBad.Load() > 0 {
		return 1
	}
	return 0
}
