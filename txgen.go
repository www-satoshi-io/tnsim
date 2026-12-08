package main

import (
	"encoding/binary"
)

// Transactions are well-formed and chained (real txids, real prevouts) but carry filler unlocking scripts: an
// indexer that does not execute scripts cannot tell them from signed ones. Never usable on a real network.

const (
	chainTxLen  = 192
	chainTxLenD = 226 // a transaction of set D: a second output, which is never spent
	chainFee    = 22
	dustValue   = 1   // satoshis of that second output
	offDust     = 188 // where it starts: value, script length, script
	offPrev     = 5
	offVout     = 37
	offR        = 48 // 32 filler bytes; [0:4] chain id, [4:12] per-chain counter
	offS        = 82
	offPub      = 116
	offValue    = 154
	offPkh      = 166
	specialID   = 0xffffffff // chain id written into funding transactions
)

var chainTpl = func() [chainTxLen]byte {
	var t [chainTxLen]byte
	t[0] = 1    // version 1
	t[4] = 1    // one input
	t[41] = 107 // unlocking script length
	t[42] = 72  // push: DER-shaped filler + sighash byte
	copy(t[43:], []byte{0x30, 0x45, 0x02, 0x21, 0x00})
	t[80], t[81] = 0x02, 0x20
	t[114] = 0x41
	t[115] = 33 // push: compressed-pubkey-shaped filler
	t[116] = 0x02
	copy(t[149:], []byte{0xff, 0xff, 0xff, 0xff})
	t[153] = 1    // one output
	t[162] = 0x19 // locking script length
	copy(t[163:], []byte{0x76, 0xa9, 0x14})
	t[186], t[187] = 0x88, 0xac
	return t
}()

// set D's transaction: the chain transaction with a second output of dustValue satoshis.
var chainTplD = func() [chainTxLenD]byte {
	var t [chainTxLenD]byte
	copy(t[:], chainTpl[:offDust]) // everything before the locktime
	t[153] = 2                     // two outputs
	t[offDust] = dustValue
	t[offDust+8] = 0x19
	copy(t[offDust+9:], []byte{0x76, 0xa9, 0x14})
	t[offDust+32], t[offDust+33] = 0x88, 0xac
	return t
}()

// AddrMode selects the shape of chain transactions. The funded chains form up to four sets, each with its own
// shape, so one simulated chain (and one indexer database) serves all workloads:
//
//	set A, chains [0, A):       chain i pays to address i % NA (the tx-blaster's shape: a few addresses with huge histories)
//	set B, chains [A, A+B):     one address per chain
//	set C, chains [A+B, DFrom): a new address for every transaction
//	set D, chains [DFrom, …):   one address per chain, and every transaction leaves a second output of dustValue
//	                            satoshis unspent at a new address: the unspent set grows by one output per transaction
type AddrMode struct {
	A, B  uint32
	NA    uint64
	DFrom uint32 // the first chain of set D
	HasD  bool   // without it set C runs to the last chain
}

func (m AddrMode) isD(chain uint32) bool { return m.HasD && chain >= m.DFrom }

// key is the address of the chain output of transaction n of a chain.
func (m AddrMode) key(chain uint32, n uint64) uint64 {
	switch {
	case chain < m.A:
		return uint64(chain) % m.NA
	case chain < m.A+m.B:
		return 1<<60 | uint64(chain)
	case m.isD(chain):
		return 1<<59 | uint64(chain)
	}
	return mix64(uint64(chain)<<32^n) | 1<<63
}

// dustKey is the address of the output that transaction n of a set-D chain leaves unspent: a new one every time.
func dustKey(chain uint32, n uint64) uint64 { return mix64(uint64(chain)<<32^n) | 1<<63 }

// cost is what one transaction takes from its chain's value; txLen is its length.
func (m AddrMode) cost(chain uint32) uint64 {
	if m.isD(chain) {
		return chainFee + dustValue
	}
	return chainFee
}

func (m AddrMode) txLen(chain uint32) int {
	if m.isD(chain) {
		return chainTxLenD
	}
	return chainTxLen
}

func pkhFromKey(k uint64, out []byte) {
	a := mix64(k + 0x9e3779b97f4a7c15)
	b := mix64(a ^ 0xbf58476d1ce4e5b9)
	c := mix64(b + k)
	binary.LittleEndian.PutUint64(out[0:], a)
	binary.LittleEndian.PutUint64(out[8:], b)
	binary.LittleEndian.PutUint32(out[16:], uint32(c))
}

func p2pkh(k uint64) []byte {
	s := make([]byte, 25)
	copy(s, []byte{0x76, 0xa9, 0x14})
	pkhFromKey(k, s[3:23])
	s[23], s[24] = 0x88, 0xac
	return s
}

// chainState is one spend chain: the next transaction spends (prev, vout) worth value and is the n-th of the chain.
type chainState struct {
	prev  Hash
	value uint64
	n     uint64
	vout  uint32
}

// buildChainTx writes the next transaction of chain id into dst (mode.txLen(id) bytes), advances the chain and
// returns the txid.
func buildChainTx(dst []byte, id uint32, c *chainState, mode AddrMode, rng *wyrand) Hash {
	n := chainTxLen
	if mode.isD(id) {
		n = chainTxLenD
		copy(dst, chainTplD[:])
		pkhFromKey(dustKey(id, c.n), dst[offDust+12:offDust+32])
	} else {
		copy(dst, chainTpl[:])
	}
	copy(dst[offPrev:], c.prev[:])
	binary.LittleEndian.PutUint32(dst[offVout:], c.vout)
	binary.LittleEndian.PutUint32(dst[offR:], id)
	binary.LittleEndian.PutUint64(dst[offR+4:], c.n)
	binary.LittleEndian.PutUint64(dst[offR+12:], rng.next())
	binary.LittleEndian.PutUint64(dst[offR+20:], rng.next())
	binary.LittleEndian.PutUint32(dst[offR+28:], uint32(rng.next())&0x7fffffff)
	binary.LittleEndian.PutUint64(dst[offS:], rng.next())
	binary.LittleEndian.PutUint64(dst[offS+8:], rng.next())
	binary.LittleEndian.PutUint64(dst[offS+16:], rng.next())
	binary.LittleEndian.PutUint64(dst[offS+24:], rng.next()&0x7fffffffffffffff)
	pk := mix64(uint64(id) + 0x1234567)
	binary.LittleEndian.PutUint64(dst[offPub+1:], pk)
	binary.LittleEndian.PutUint64(dst[offPub+9:], mix64(pk))
	binary.LittleEndian.PutUint64(dst[offPub+17:], mix64(pk+1))
	binary.LittleEndian.PutUint64(dst[offPub+25:], mix64(pk+2))
	v := c.value - mode.cost(id)
	binary.LittleEndian.PutUint64(dst[offValue:], v)
	pkhFromKey(mode.key(id, c.n), dst[offPkh:offPkh+20])
	h := dsha(dst[:n])
	c.prev, c.value, c.vout = h, v, 0
	c.n++
	return h
}

// isChainTx reports whether b has the fixed layout buildChainTx writes.
func isChainTx(b []byte) bool {
	return (len(b) == chainTxLen && b[153] == 1 || len(b) == chainTxLenD && b[153] == 2) &&
		b[4] == 1 && b[41] == 107 && b[162] == 0x19 && binary.LittleEndian.Uint32(b[offR:]) != specialID
}

const efMarker = "\x00\x00\x00\x00\x00\xef"

// chainTxEF returns the Extended Format (BIP-239) form of a chain transaction: the previous output's value and
// locking script follow each input. Both are derived from the transaction itself (the outputs' values + fee; the
// chain's previous address).
func chainTxEF(b []byte, mode AddrMode) []byte {
	return appendChainTxEF(make([]byte, 0, len(b)+40), b, mode)
}

// appendChainTxEF appends the Extended Format form of chain transaction b (which must not alias out's spare capacity).
func appendChainTxEF(out, b []byte, mode AddrMode) []byte {
	id := binary.LittleEndian.Uint32(b[offR:])
	n := binary.LittleEndian.Uint64(b[offR+4:])
	out = append(out, b[0:4]...)
	out = append(out, efMarker...)
	out = append(out, b[4:153]...)
	spent := binary.LittleEndian.Uint64(b[offValue:]) + chainFee
	if b[153] == 2 {
		spent += binary.LittleEndian.Uint64(b[offDust:])
	}
	out = binary.LittleEndian.AppendUint64(out, spent)
	out = append(out, 0x19)
	var prevN uint64
	if n > 0 {
		prevN = n - 1
	}
	out = append(out, p2pkh(mode.key(id, prevN))...)
	out = append(out, b[153:]...)
	return out
}

type txOut struct {
	value  uint64
	script []byte
}

// buildTx builds a one-input transaction with filler unlocking script (funding fan-outs). It returns the
// standard and the Extended Format serialisations.
func buildTx(prev Hash, vout uint32, prevValue uint64, prevScript []byte, outs []txOut, rng *wyrand) (std, ef []byte) {
	in := make([]byte, 0, 160)
	in = append(in, prev[:]...)
	in = binary.LittleEndian.AppendUint32(in, vout)
	in = append(in, 107, 72, 0x30, 0x45, 0x02, 0x21, 0x00)
	fill := make([]byte, 32)
	binary.LittleEndian.PutUint32(fill, specialID)
	for i := 4; i < 32; i += 4 {
		binary.LittleEndian.PutUint32(fill[i:], uint32(rng.next())&0x7fffffff)
	}
	in = append(in, fill...)
	in = append(in, 0x02, 0x20)
	for i := 0; i < 32; i += 4 {
		binary.LittleEndian.PutUint32(fill[i:], uint32(rng.next())&0x7fffffff)
	}
	in = append(in, fill...)
	in = append(in, 0x41, 33, 0x02)
	for i := 0; i < 32; i += 4 {
		binary.LittleEndian.PutUint32(fill[i:], uint32(rng.next()))
	}
	in = append(in, fill...)
	in = append(in, 0xff, 0xff, 0xff, 0xff)

	tail := putVarInt(nil, uint64(len(outs)))
	for _, o := range outs {
		tail = binary.LittleEndian.AppendUint64(tail, o.value)
		tail = putVarInt(tail, uint64(len(o.script)))
		tail = append(tail, o.script...)
	}
	tail = append(tail, 0, 0, 0, 0)

	std = append(std, 1, 0, 0, 0, 1)
	std = append(std, in...)
	std = append(std, tail...)

	ef = append(ef, 1, 0, 0, 0)
	ef = append(ef, efMarker...)
	ef = append(ef, 1)
	ef = append(ef, in...)
	ef = binary.LittleEndian.AppendUint64(ef, prevValue)
	ef = putVarInt(ef, uint64(len(prevScript)))
	ef = append(ef, prevScript...)
	ef = append(ef, tail...)
	return std, ef
}

func scriptNum(v uint32) []byte {
	if v == 0 {
		return []byte{0}
	}
	var b []byte
	for x := v; x > 0; x >>= 8 {
		b = append(b, byte(x))
	}
	if b[len(b)-1]&0x80 != 0 {
		b = append(b, 0)
	}
	return append([]byte{byte(len(b))}, b...)
}

// buildCoinbase returns a coinbase transaction for height. Amounts are not consensus-valid on purpose: the
// funding output carries whatever the spend chains need.
func buildCoinbase(height uint32, extra uint64, outs []txOut) []byte {
	sc := scriptNum(height)
	sc = append(sc, "/tnsim/"...)
	sc = binary.LittleEndian.AppendUint64(sc, extra)
	tx := []byte{1, 0, 0, 0, 1}
	tx = append(tx, make([]byte, 32)...)
	tx = append(tx, 0xff, 0xff, 0xff, 0xff)
	tx = putVarInt(tx, uint64(len(sc)))
	tx = append(tx, sc...)
	tx = append(tx, 0xff, 0xff, 0xff, 0xff)
	tx = putVarInt(tx, uint64(len(outs)))
	for _, o := range outs {
		tx = binary.LittleEndian.AppendUint64(tx, o.value)
		tx = putVarInt(tx, uint64(len(o.script)))
		tx = append(tx, o.script...)
	}
	return append(tx, 0, 0, 0, 0)
}

// txmeta record content of an ADD (stores/utxo/meta Data.MetaBytes): fee u64, size u64, flags u8, then the
// TxInpoints: parent count u32, parent hashes, and per parent a count word followed by its output indexes.
func appendTxMeta(dst []byte, fee, size uint64, parent Hash, vout uint32) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, fee)
	dst = binary.LittleEndian.AppendUint64(dst, size)
	dst = append(dst, 0x08) // flags as the validator publishes them: Locked (seen on a mainnet node's topic, 2026-12-06)
	dst = binary.LittleEndian.AppendUint32(dst, 1)
	dst = append(dst, parent[:]...)
	dst = binary.LittleEndian.AppendUint32(dst, 1)
	return binary.LittleEndian.AppendUint32(dst, vout)
}

const txMetaLen = 17 + 4 + 32 + 8

// appendTxMetaEntry appends one v1 batch entry: hash, action 0 (ADD), content length, content.
func appendTxMetaEntry(dst []byte, id Hash, fee, size uint64, parent Hash, vout uint32) []byte {
	dst = append(dst, id[:]...)
	dst = append(dst, 0)
	dst = binary.LittleEndian.AppendUint32(dst, txMetaLen)
	return appendTxMeta(dst, fee, size, parent, vout)
}
