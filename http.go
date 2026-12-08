package main

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

// The asset-API routes an Electrum indexer reads from a Teranode (v0.16.1 shapes), plus /sim/* controls.

func (s *Sim) headerJSON(b blockRec) map[string]any {
	var prev, mr Hash
	copy(prev[:], b.Header[4:36])
	copy(mr[:], b.Header[36:68])
	return map[string]any{"hash": b.Hash.String(), "version": binary.LittleEndian.Uint32(b.Header[0:]),
		"previousblockhash": prev.String(), "merkleroot": mr.String(), "time": b.Time,
		"bits": fmt.Sprintf("%08x", binary.LittleEndian.Uint32(b.Header[72:])), "nonce": b.Nonce, "height": b.Height,
		"txCount": b.TxCount, "sizeInBytes": b.Size, "miner": s.cfg.MinerTag, "invalid": false, "processed_at": nil}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	e := json.NewEncoder(w)
	e.SetIndent("", "  ")
	_ = e.Encode(v)
}

func httpErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"message": msg})
}

var bufPool = sync.Pool{New: func() any { b := make([]byte, 0, 2<<20); return &b }}

// putBuf returns a buffer to the pool unless one large answer has grown it beyond what is worth keeping.
func putBuf(bp *[]byte, b []byte) {
	if cap(b) <= 16<<20 {
		*bp = b[:0]
		bufPool.Put(bp)
	}
}

func (s *Sim) Handler(ws http.Handler) http.Handler {
	mux := http.NewServeMux()
	api := "/api/v1"

	mux.HandleFunc("GET /alive", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("OK")) })
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("OK")) })

	mux.HandleFunc("GET "+api+"/bestblockheader/json", func(w http.ResponseWriter, r *http.Request) {
		s.nPoll.Add(1)
		writeJSON(w, 200, s.headerJSON(*s.tip.Load()))
	})
	mux.HandleFunc("GET "+api+"/bestblockheader", func(w http.ResponseWriter, r *http.Request) {
		t := s.tip.Load()
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(t.Header[:])
	})
	mux.HandleFunc("GET "+api+"/service/heights", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, "{\"block_assembly_height\":%d,\"block_persister_height\":%d}\n", s.tip.Load().Height, s.persist.Load())
	})
	mux.HandleFunc("GET "+api+"/blockstats", func(w http.ResponseWriter, r *http.Request) {
		s.chMu.RLock()
		var txs, size uint64
		for _, b := range s.blocks[1:] {
			txs += b.TxCount
			size += b.Size
		}
		n := len(s.blocks) - 1
		first, last := s.blocks[0].Time, s.blocks[len(s.blocks)-1].Time
		if n > 0 {
			first = s.blocks[1].Time
		}
		s.chMu.RUnlock()
		d := float64(n)
		if n == 0 {
			d = 1
		}
		writeJSON(w, 200, map[string]any{"block_count": n, "tx_count": txs, "max_height": n,
			"avg_block_size": float64(size) / d, "avg_tx_count_per_block": float64(txs) / d,
			"first_block_time": first, "last_block_time": last, "chain_work": ""})
	})
	mux.HandleFunc("GET /v1/policy", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, "{\"timestamp\":%q,\"policy\":{\"maxscriptsizepolicy\":100000000,\"maxtxsigopscountspolicy\":4294967295,\"maxtxsizepolicy\":100000000,\"miningFee\":{\"satoshis\":100,\"bytes\":1000},\"standardFormatSupported\":true}}\n",
			time.Now().UTC().Format(time.RFC3339Nano))
	})

	header := func(asJSON bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			h, ok := hashFromStr(r.PathValue("hash"))
			if !ok {
				httpErr(w, 400, "invalid hash")
				return
			}
			ht, ok := s.heightOf(h)
			if !ok {
				httpErr(w, 404, "block header not found")
				return
			}
			b, _ := s.header(ht)
			if asJSON {
				writeJSON(w, 200, s.headerJSON(b))
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(b.Header[:])
		}
	}
	mux.HandleFunc("GET "+api+"/header/{hash}", header(false))
	mux.HandleFunc("GET "+api+"/header/{hash}/json", header(true))

	// headers_from_common_ancestor/:tip?block_locator_hashes=<64-hex…>&n=N: the first locator hash found on the
	// chain, then its successors in ascending order, at most N headers.
	fromAncestor := func(asJSON bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if _, ok := hashFromStr(r.PathValue("hash")); !ok {
				httpErr(w, 400, "invalid hash string")
				return
			}
			loc := r.URL.Query().Get("block_locator_hashes")
			if len(loc) == 0 || len(loc)%64 != 0 {
				httpErr(w, 400, "block locator hashes length must be a multiple of 64")
				return
			}
			n, _ := strconv.Atoi(r.URL.Query().Get("n"))
			if n <= 0 {
				n = 100
			}
			if n > 10000 {
				n = 10000
			}
			start, found := uint32(0), false
			for i := 0; i < len(loc) && !found; i += 64 {
				if h, ok := hashFromStr(loc[i : i+64]); ok {
					start, found = s.heightOf(h)
				}
			}
			if !found {
				httpErr(w, 404, "common ancestor not found")
				return
			}
			s.chMu.RLock()
			end := int(start) + n
			if end > len(s.blocks) {
				end = len(s.blocks)
			}
			recs := append([]blockRec(nil), s.blocks[start:end]...)
			s.chMu.RUnlock()
			if asJSON {
				out := make([]map[string]any, len(recs))
				for i, b := range recs {
					out[i] = s.headerJSON(b)
				}
				writeJSON(w, 200, out)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			for _, b := range recs {
				_, _ = w.Write(b.Header[:])
			}
		}
	}
	mux.HandleFunc("GET "+api+"/headers_from_common_ancestor/{hash}", fromAncestor(false))
	mux.HandleFunc("GET "+api+"/headers_from_common_ancestor/{hash}/json", fromAncestor(true))

	mux.HandleFunc("GET "+api+"/subtree/{hash}", func(w http.ResponseWriter, r *http.Request) {
		h, ok := hashFromStr(r.PathValue("hash"))
		if !ok {
			httpErr(w, 400, "invalid hash")
			return
		}
		s.nGetSubtree.Add(1)
		w.Header().Set("Content-Type", "application/octet-stream")
		s.regMu.RLock()
		st := s.byHash[h]
		s.regMu.RUnlock()
		if st != nil {
			// copied under the lock and written after it: a client that reads slowly must not hold up the eviction
			// of the subtree (its memory is reused afterwards)
			bp := bufPool.Get().(*[]byte)
			st.mu.RLock()
			ok := st.seq != 0 && st.root == h
			out := (*bp)[:0]
			if ok {
				out = append(out, st.ids[:st.n*32]...)
			}
			st.mu.RUnlock()
			if ok {
				n, _ := w.Write(out)
				s.bytesOut.Add(uint64(n))
			}
			putBuf(bp, out)
			if ok {
				return
			}
		}
		// no longer in memory: the archive's .subtree file (64-byte head, 48 bytes per node)
		if s.cfg.DataDir == "" {
			httpErr(w, 404, "subtree not found")
			return
		}
		b, err := os.ReadFile(s.subtreePath(h, ".subtree"))
		if err != nil || len(b) < 64 {
			httpErr(w, 404, "subtree not found")
			return
		}
		n := (len(b) - 64) / 48
		if c := binary.LittleEndian.Uint64(b[56:]); c < uint64(n) {
			n = int(c)
		}
		out := make([]byte, 0, n*32)
		for i := 0; i < n; i++ {
			out = append(out, b[64+i*48:64+i*48+32]...)
		}
		_, _ = w.Write(out)
	})

	// POST subtree/:hash/txs: body = txids back to back; answer = the transactions in the order asked; 404 if the
	// subtree or any transaction is unknown. As on the node, the bodies are Extended Format while the subtree's
	// block is not persisted (the node reads them from its UTXO store) and standard format afterwards (it reads the
	// .subtreeData file); post_std=1 on a run forces standard format.
	mux.HandleFunc("POST "+api+"/subtree/{hash}/txs", func(w http.ResponseWriter, r *http.Request) {
		t0 := time.Now()
		h, ok := hashFromStr(r.PathValue("hash"))
		if !ok {
			httpErr(w, 400, "invalid subtree hash string")
			return
		}
		s.regMu.RLock()
		st := s.byHash[h]
		s.regMu.RUnlock()
		if st == nil {
			httpErr(w, 404, "subtree "+h.String()+" not found")
			return
		}
		st.mu.RLock()
		most := int64(st.n) * 32 // no request needs more txids than the subtree has nodes
		st.mu.RUnlock()
		ids, err := io.ReadAll(io.LimitReader(r.Body, most+1))
		if err != nil || len(ids)%32 != 0 || int64(len(ids)) > most {
			httpErr(w, 400, "invalid request body")
			return
		}
		if t := s.slowTill.Load(); t != 0 && t0.UnixNano() < t {
			tn := s.tun.Load()
			d := tn.SlowMin
			if tn.SlowMax > tn.SlowMin {
				d += time.Duration(rand.Int64N(int64(tn.SlowMax - tn.SlowMin)))
			}
			time.Sleep(d)
		}
		bp := bufPool.Get().(*[]byte)
		out := (*bp)[:0]
		s.nPostReq.Add(1)
		st.mu.RLock()
		ef := st.height > s.persist.Load() && !s.tun.Load().PostStd
		st.mu.RUnlock()
		var one [chainTxLenD]byte
		for i := 0; i < len(ids); i += 32 {
			var found bool
			start := len(out)
			if out, found = s.lookup(ids[i:i+32], out); found && ef {
				if b := out[start:]; isChainTx(b) {
					n := copy(one[:], b)
					out = appendChainTxEF(out[:start], one[:n], s.cfg.Mode)
				} else {
					s.spMu.RLock()
					sp, ok := s.special[Hash(ids[i:i+32])]
					s.spMu.RUnlock()
					if ok {
						out = append(out[:start], sp[1]...)
					}
				}
			} else if !found {
				s.spMu.RLock()
				var id Hash
				copy(id[:], ids[i:])
				sp, ok := s.special[id]
				s.spMu.RUnlock()
				if !ok {
					s.nPostMiss.Add(1)
					putBuf(bp, out)
					httpErr(w, 404, "transaction not found")
					return
				}
				out = append(out, sp[0]...)
			}
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(out)))
		n, _ := w.Write(out)
		s.nPostTx.Add(uint64(len(ids) / 32))
		s.bytesOut.Add(uint64(n))
		s.postNanos.Add(uint64(time.Since(t0)))
		putBuf(bp, out)
	})

	// GET tx/:hash: Extended Format, as the node serves it.
	mux.HandleFunc("GET "+api+"/tx/{hash}", func(w http.ResponseWriter, r *http.Request) {
		h, ok := hashFromStr(r.PathValue("hash"))
		if !ok {
			httpErr(w, 400, "invalid hash")
			return
		}
		s.nGetTx.Add(1)
		s.spMu.RLock()
		sp, isSp := s.special[h]
		s.spMu.RUnlock()
		var out []byte
		if isSp {
			out = sp[1]
		} else if b, found := s.lookup(h[:], nil); found {
			if isChainTx(b) {
				out = chainTxEF(b, s.cfg.Mode)
			} else {
				out = b
			}
		} else {
			s.nGetTxMiss.Add(1)
			httpErr(w, 404, "transaction not found")
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		n, _ := w.Write(out)
		s.bytesOut.Add(uint64(n))
	})

	// repair routes: the archive files without their 8-byte file magic
	mux.HandleFunc("GET "+api+"/block/{hash}", func(w http.ResponseWriter, r *http.Request) {
		h, ok := hashFromStr(r.PathValue("hash"))
		if !ok {
			httpErr(w, 400, "invalid hash")
			return
		}
		if s.cfg.DataDir == "" {
			httpErr(w, 404, "not found")
			return
		}
		hs := h.String()
		serveArchive(w, filepath.Join(s.cfg.DataDir, "blockstore", hs[62:], hs+".block"))
	})
	mux.HandleFunc("GET "+api+"/subtree_data/{hash}", func(w http.ResponseWriter, r *http.Request) {
		h, ok := hashFromStr(r.PathValue("hash"))
		if !ok {
			httpErr(w, 400, "invalid hash")
			return
		}
		if s.cfg.DataDir == "" {
			httpErr(w, 404, "not found")
			return
		}
		serveArchive(w, s.subtreePath(h, ".subtreeData"))
	})

	// simulator controls
	mux.HandleFunc("GET /sim/stats", func(w http.ResponseWriter, r *http.Request) { writeJSON(w, 200, s.Stats()) })
	mux.HandleFunc("POST /sim/cut", func(w http.ResponseWriter, r *http.Request) {
		j := s.Cut()
		writeJSON(w, 200, map[string]any{"height": j.height, "subtrees": len(j.subs)})
	})
	mux.HandleFunc("GET /sim/tx/{hash}/hex", func(w http.ResponseWriter, r *http.Request) {
		h, ok := hashFromStr(r.PathValue("hash"))
		if !ok {
			httpErr(w, 400, "invalid hash")
			return
		}
		if b, found := s.lookup(h[:], nil); found {
			_, _ = w.Write([]byte(hex.EncodeToString(b)))
			return
		}
		httpErr(w, 404, "not in memory")
	})
	if ws != nil {
		mux.Handle("/connection/websocket", ws)
	}
	return mux
}

func serveArchive(w http.ResponseWriter, path string) {
	f, err := os.Open(path)
	if err != nil {
		httpErr(w, 404, "not found")
		return
	}
	defer f.Close()
	if _, err := f.Seek(8, io.SeekStart); err != nil {
		httpErr(w, 500, "read error")
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = io.Copy(w, f)
}
