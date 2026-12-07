package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math/bits"
)

// Hash is a double-SHA256 digest in internal (little-endian) byte order, as stored in files and on the wire.
type Hash [32]byte

// String returns the display form (byte-reversed hex), as block explorers and Teranode's JSON show it.
func (h Hash) String() string {
	var r [32]byte
	for i := 0; i < 32; i++ {
		r[i] = h[31-i]
	}
	return hex.EncodeToString(r[:])
}

func hashFromStr(s string) (Hash, bool) {
	var h Hash
	if len(s) != 64 {
		return h, false
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return h, false
	}
	for i := 0; i < 32; i++ {
		h[i] = b[31-i]
	}
	return h, true
}

func dsha(b []byte) Hash {
	a := sha256.Sum256(b)
	return sha256.Sum256(a[:])
}

// merkleRoot is Bitcoin's merkle root (duplicate the last node of an odd level) over 32-byte leaves laid out
// back to back in ids. It equals go-subtree's RootHash for any leaf count. ids is not modified.
func merkleRoot(ids []byte) Hash {
	n := len(ids) / 32
	if n == 0 {
		return Hash{}
	}
	if n == 1 {
		var h Hash
		copy(h[:], ids)
		return h
	}
	// first level reads from ids, later levels work in place in lvl
	lvl := make([]byte, ((n+1)/2)*32)
	var pair [64]byte
	for i := 0; i < n; i += 2 {
		copy(pair[:32], ids[i*32:i*32+32])
		if i+1 < n {
			copy(pair[32:], ids[(i+1)*32:(i+1)*32+32])
		} else {
			copy(pair[32:], ids[i*32:i*32+32])
		}
		h := dsha(pair[:])
		copy(lvl[(i/2)*32:], h[:])
	}
	n = (n + 1) / 2
	for n > 1 {
		for i := 0; i < n; i += 2 {
			copy(pair[:32], lvl[i*32:i*32+32])
			if i+1 < n {
				copy(pair[32:], lvl[(i+1)*32:(i+1)*32+32])
			} else {
				copy(pair[32:], lvl[i*32:i*32+32])
			}
			h := dsha(pair[:])
			copy(lvl[(i/2)*32:], h[:])
		}
		n = (n + 1) / 2
	}
	var h Hash
	copy(h[:], lvl[:32])
	return h
}

func putVarInt(b []byte, v uint64) []byte {
	switch {
	case v < 0xfd:
		return append(b, byte(v))
	case v <= 0xffff:
		return append(b, 0xfd, byte(v), byte(v>>8))
	case v <= 0xffffffff:
		return append(b, 0xfe, byte(v), byte(v>>8), byte(v>>16), byte(v>>24))
	default:
		b = append(b, 0xff)
		return binary.LittleEndian.AppendUint64(b, v)
	}
}

func varIntLen(v uint64) int {
	switch {
	case v < 0xfd:
		return 1
	case v <= 0xffff:
		return 3
	case v <= 0xffffffff:
		return 5
	}
	return 9
}

// readVarInt returns the value and the number of bytes read (0 if b is too short).
func readVarInt(b []byte) (uint64, int) {
	if len(b) == 0 {
		return 0, 0
	}
	switch b[0] {
	case 0xfd:
		if len(b) < 3 {
			return 0, 0
		}
		return uint64(binary.LittleEndian.Uint16(b[1:])), 3
	case 0xfe:
		if len(b) < 5 {
			return 0, 0
		}
		return uint64(binary.LittleEndian.Uint32(b[1:])), 5
	case 0xff:
		if len(b) < 9 {
			return 0, 0
		}
		return binary.LittleEndian.Uint64(b[1:]), 9
	}
	return uint64(b[0]), 1
}

// txLen returns the length of the standard-format transaction at the start of b (0 if malformed or truncated).
func txLen(b []byte) int {
	p := 4
	if len(b) < 10 {
		return 0
	}
	nin, k := readVarInt(b[p:])
	if k == 0 {
		return 0
	}
	p += k
	for i := uint64(0); i < nin; i++ {
		p += 36
		if p > len(b) {
			return 0
		}
		sl, k := readVarInt(b[p:])
		if k == 0 || sl > uint64(len(b)) { // the bound also keeps the sum below from overflowing
			return 0
		}
		p += k + int(sl) + 4
		if p > len(b) {
			return 0
		}
	}
	nout, k := readVarInt(b[p:])
	if k == 0 {
		return 0
	}
	p += k
	for i := uint64(0); i < nout; i++ {
		p += 8
		if p > len(b) {
			return 0
		}
		sl, k := readVarInt(b[p:])
		if k == 0 || sl > uint64(len(b)) {
			return 0
		}
		p += k + int(sl)
		if p > len(b) {
			return 0
		}
	}
	p += 4
	if p > len(b) {
		return 0
	}
	return p
}

// wyrand: small fast PRNG for filler bytes (not cryptographic).
type wyrand uint64

func (r *wyrand) next() uint64 {
	*r += 0xa0761d6478bd642f
	hi, lo := bits.Mul64(uint64(*r), uint64(*r)^0xe7037ed1a0b428db)
	return hi ^ lo
}

func mix64(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

// efToStd parses the transaction at the start of b, in Extended Format (BIP-239) or standard format, and returns
// its standard serialisation (what the txid is hashed over) and the number of bytes it occupied (0 if malformed).
func efToStd(b []byte, scratch []byte) (std []byte, used int) {
	if len(b) < 10 || string(b[4:10]) != efMarker {
		l := txLen(b)
		if l == 0 {
			return nil, 0
		}
		return b[:l], l
	}
	std = append(scratch[:0], b[:4]...)
	p := 10
	nin, k := readVarInt(b[p:])
	if k == 0 {
		return nil, 0
	}
	std = append(std, b[p:p+k]...)
	p += k
	for i := uint64(0); i < nin; i++ {
		if p+36 > len(b) {
			return nil, 0
		}
		sl, k := readVarInt(b[p+36:])
		if k == 0 || sl > uint64(len(b)) {
			return nil, 0
		}
		e := p + 36 + k + int(sl) + 4
		if e+8 > len(b) {
			return nil, 0
		}
		std = append(std, b[p:e]...)
		p = e + 8
		pl, k := readVarInt(b[p:])
		if k == 0 || pl > uint64(len(b)) || p+k+int(pl) > len(b) {
			return nil, 0
		}
		p += k + int(pl)
	}
	q := p
	nout, k := readVarInt(b[p:])
	if k == 0 {
		return nil, 0
	}
	p += k
	for i := uint64(0); i < nout; i++ {
		if p+8 > len(b) {
			return nil, 0
		}
		sl, k := readVarInt(b[p+8:])
		if k == 0 || sl > uint64(len(b)) || p+8+k+int(sl) > len(b) {
			return nil, 0
		}
		p += 8 + k + int(sl)
	}
	if p+4 > len(b) {
		return nil, 0
	}
	p += 4
	return append(std, b[q:p]...), p
}
