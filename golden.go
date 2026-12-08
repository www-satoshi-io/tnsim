package main

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
)

// goldenMain checks this program's readers and writers against files and answers captured from a real
// Teranode v0.16.1 (bench node, blocks 258 and 259): tnsim golden <dir>.

type parsedBlock struct {
	header   [80]byte
	txCount  uint64
	size     uint64
	subtrees []Hash
	coinbase []byte
	height   uint64
}

func parseBlockFile(b []byte) (*parsedBlock, error) {
	if len(b) < 8+80 || string(b[:8]) != magicBlock {
		return nil, fmt.Errorf("not a block file")
	}
	p := &parsedBlock{}
	copy(p.header[:], b[8:88])
	o, short := 88, false
	rd := func() uint64 {
		v, k := readVarInt(b[o:])
		short = short || k == 0
		o += k
		return v
	}
	p.txCount, p.size = rd(), rd()
	n := rd()
	if short || n > uint64(len(b)-o)/32 {
		return nil, fmt.Errorf("block file is cut short")
	}
	for i := uint64(0); i < n; i++ {
		var h Hash
		copy(h[:], b[o:o+32])
		p.subtrees = append(p.subtrees, h)
		o += 32
	}
	l := txLen(b[o:])
	if l == 0 {
		return nil, fmt.Errorf("coinbase does not parse")
	}
	p.coinbase = b[o : o+l]
	o += l
	p.height = rd()
	bump := rd()
	if short || bump > uint64(len(b)-o) {
		return nil, fmt.Errorf("block file is cut short")
	}
	o += int(bump)
	if o != len(b) {
		return nil, fmt.Errorf("%d trailing bytes", len(b)-o)
	}
	return p, nil
}

// parseSubtreeFile returns the stored root, fee and size totals and the nodes' hashes, fees and sizes.
func parseSubtreeFile(b []byte) (root Hash, fees, size uint64, ids []byte, nfee, nsize []uint64, err error) {
	if len(b) < 72 || string(b[:8]) != magicSubtree {
		err = fmt.Errorf("not a subtree file")
		return
	}
	copy(root[:], b[8:40])
	fees, size = binary.LittleEndian.Uint64(b[40:]), binary.LittleEndian.Uint64(b[48:])
	n := int(binary.LittleEndian.Uint64(b[56:]))
	if n < 0 || n > len(b)/48 || len(b) != 64+n*48+8 {
		err = fmt.Errorf("length %d does not fit %d nodes", len(b), n)
		return
	}
	for i := 0; i < n; i++ {
		o := 64 + i*48
		ids = append(ids, b[o:o+32]...)
		nfee = append(nfee, binary.LittleEndian.Uint64(b[o+32:]))
		nsize = append(nsize, binary.LittleEndian.Uint64(b[o+40:]))
	}
	return
}

// subtreeDataTxids parses a .subtreeData file into txids (back to back) and lengths.
func subtreeDataTxids(b []byte) (ids []byte, lens []int, err error) {
	if len(b) < 8 || string(b[:8]) != magicSubtreeData {
		return nil, nil, fmt.Errorf("not a subtreeData file")
	}
	for o := 8; o < len(b); {
		l := txLen(b[o:])
		if l == 0 {
			return nil, nil, fmt.Errorf("transaction at offset %d does not parse", o)
		}
		h := dsha(b[o : o+l])
		ids = append(ids, h[:]...)
		lens = append(lens, l)
		o += l
	}
	return ids, lens, nil
}

func goldenMain(args []string) int {
	if len(args) != 1 {
		fmt.Println("usage: tnsim golden <dir>")
		return 2
	}
	dir := args[0]
	fail := 0
	check := func(name string, ok bool, detail string) {
		st := "ok  "
		if !ok {
			st = "FAIL"
			fail++
		}
		fmt.Printf("%s %-58s %s\n", st, name, detail)
	}
	rd := func(n string) []byte {
		b, err := os.ReadFile(filepath.Join(dir, n))
		if err != nil {
			fmt.Printf("FAIL read %s: %v\n", n, err)
			fail++
		}
		return b
	}

	g := dsha(genesisHeader[:])
	check("regtest genesis hash", g.String() == "0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206", g.String())

	gb0, _ := hex.DecodeString(genesisBlockFile)
	if pg, err := parseBlockFile(gb0); err != nil {
		check("embedded genesis block file parses", false, fmt.Sprint(err))
	} else {
		check("embedded genesis block file: header, coinbase = merkle root", pg.header == genesisHeader && bytes.Equal(func() []byte { h := dsha(pg.coinbase); return h[:] }(), pg.header[36:68]) && pg.txCount == 1 && pg.height == 0, "")
	}

	// a full subtree, first of block 258 (coinbase placeholder in slot 0)
	st0 := rd("st0.subtree")
	root, fees, size, ids, nfee, nsize, err := parseSubtreeFile(st0)
	check("st0.subtree parses", err == nil, fmt.Sprint(err))
	if err == nil {
		want, _ := hashFromStr(string(bytes.TrimSpace(rd("st0.txt"))))
		check("st0 stored root = file name", root == want, root.String())
		check("st0 merkle root over nodes = stored root", merkleRoot(ids) == root, "")
		// rebuild through this program's writer
		s := &subtree{n: len(ids) / 32, ids: ids, root: root, feeSum: fees}
		s.offs = make([]uint32, s.n+1)
		s.fees = make([]uint32, s.n)
		for i := 0; i < s.n; i++ {
			s.offs[i+1] = s.offs[i] + uint32(nsize[i])
			s.fees[i] = uint32(nfee[i])
		}
		s.body = make([]byte, s.offs[s.n])
		check("st0 size total = sum of node sizes", uint64(len(s.body)) == size, fmt.Sprint(size))
		check("st0.subtree re-serialises byte for byte", bytes.Equal(serializeSubtree(s), st0), "")
		dids, lens, err := subtreeDataTxids(rd("st0.subtreeData"))
		check("st0.subtreeData parses", err == nil, fmt.Sprint(err))
		if err == nil {
			check("st0.subtreeData tx count = nodes", len(lens) == s.n, fmt.Sprint(len(lens)))
			check("st0.subtreeData txids = nodes 1..n", bytes.Equal(dids[32:], ids[32:]), "")
			same := true
			for i := 1; i < s.n && i < len(lens); i++ {
				same = same && uint64(lens[i]) == nsize[i]
			}
			check("st0.subtreeData tx lengths = node sizes", same, "")
			apiIDs := rd("st0.bin")
			check("GET subtree/:hash = node hashes", bytes.Equal(apiIDs, ids), "")
			// block 258: 184 subtrees; root = merkle over subtree roots with the coinbase in slot 0 of the first
			blk, err := parseBlockFile(rd("258.block"))
			check("258.block parses", err == nil, fmt.Sprint(err))
			if err == nil {
				check("258 first subtree = st0", blk.subtrees[0] == root, "")
				check("258 coinbase = slot 0 of st0.subtreeData", dsha(blk.coinbase) == Hash(dids[:32]), "")
				ids0 := append([]byte(nil), ids...)
				cb := dsha(blk.coinbase)
				copy(ids0, cb[:])
				r0 := merkleRoot(ids0)
				roots := append([]byte(nil), r0[:]...)
				for _, h := range blk.subtrees[1:] {
					roots = append(roots, h[:]...)
				}
				mr := merkleRoot(roots)
				check("258 merkle root (184 subtrees)", bytes.Equal(mr[:], blk.header[36:68]), mr.String())
				check("258 tx count = 184 x 32768", blk.txCount == 184*32768, fmt.Sprint(blk.txCount))
				hh := dsha(blk.header[:])
				check("258 header hash + proof of work", hh.String() == string(bytes.TrimSpace(rd("h258.txt"))) && hh[31] < 0x80, hh.String())
				check("GET header/:hash = header bytes", bytes.Equal(rd("header258.bin"), blk.header[:]), "")
			}
		}
	}

	// block 259: one incomplete subtree
	blk, err := parseBlockFile(rd("259.block"))
	check("259.block parses", err == nil, fmt.Sprint(err))
	if err == nil {
		root, fees, size, ids, _, _, err := parseSubtreeFile(rd("st259.subtree"))
		check("st259.subtree parses", err == nil, fmt.Sprint(err))
		_ = fees
		if err == nil {
			check("st259 merkle root over nodes = stored root (incomplete subtree)", merkleRoot(ids) == root && root == blk.subtrees[0], "")
			ids0 := append([]byte(nil), ids...)
			cb := dsha(blk.coinbase)
			copy(ids0, cb[:])
			mr := merkleRoot(ids0)
			check("259 merkle root (one incomplete subtree)", bytes.Equal(mr[:], blk.header[36:68]), "")
			check("259 tx count = nodes", blk.txCount == uint64(len(ids)/32), fmt.Sprint(blk.txCount))
			want := 80 + uint64(varIntLen(blk.txCount)) + uint64(len(blk.coinbase)) + size
			check("259 size = 80 + varint + coinbase + subtree size", blk.size == want, fmt.Sprintf("%d vs %d", blk.size, want))
			// rebuild the .block bytes
			out := append([]byte(magicBlock), blk.header[:]...)
			out = putVarInt(out, blk.txCount)
			out = putVarInt(out, blk.size)
			out = putVarInt(out, 1)
			out = append(out, root[:]...)
			out = append(out, blk.coinbase...)
			out = putVarInt(out, blk.height)
			out = putVarInt(out, 0)
			check("259.block re-serialises byte for byte", bytes.Equal(out, rd("259.block")), "")
		}
	}

	// POST subtree/:hash/txs answer (standard format, request order) and GET tx/:hash (Extended Format)
	req, ans := rd("ids4.bin"), rd("txs4.bin")
	o, okAll := 0, len(req) == 4*32
	for i := 0; okAll && i < 4; i++ {
		l := txLen(ans[o:])
		okAll = l > 0 && dsha(ans[o:o+l]) == Hash(req[i*32:i*32+32])
		o += l
	}
	check("POST subtree/txs: standard format in request order", okAll && o == len(ans), "")
	ef := rd("tx1.bin")
	if l := txLen(ans); l > 0 && len(ef) > 10 {
		std := ans[:l]
		// 1-input layout: version | marker | input … sequence | prev value | prev script | outputs | locktime
		inEnd := 5 + 36 + 1 + int(std[41]) + 4
		reb := append([]byte(nil), std[:4]...)
		reb = append(reb, efMarker...)
		reb = append(reb, std[4:inEnd]...)
		extra := len(ef) - len(std) - 6
		reb = append(reb, ef[len(reb):len(reb)+extra]...)
		reb = append(reb, std[inEnd:]...)
		check("GET tx/:hash: Extended Format layout", bytes.Equal(reb, ef) && extra == 8+1+25, fmt.Sprint(extra))
	}

	// this program's own chain transaction through the same parsers
	rng := wyrand(1)
	c := chainState{value: 1000000, n: 1}
	var tx [chainTxLen]byte
	id := buildChainTx(tx[:], 7, &c, AddrMode{A: 10, NA: 2}, &rng)
	check("own chain tx parses, 192 bytes", txLen(tx[:]) == chainTxLen && dsha(tx[:]) == id && isChainTx(tx[:]), "")
	efo := chainTxEF(tx[:], AddrMode{A: 10, NA: 2})
	check("own chain tx EF: +40 bytes, value + fee", len(efo) == chainTxLen+40 &&
		binary.LittleEndian.Uint64(efo[159:]) == 1000000, "")
	back, used := efToStd(efo, make([]byte, 0, 512))
	check("own chain tx EF converts back to the standard bytes", used == len(efo) && bytes.Equal(back, tx[:]), "")
	// set D: a second output of dustValue satoshis, never spent
	md := AddrMode{A: 10, NA: 2, DFrom: 20, HasD: true}
	cd := chainState{value: 1000000, n: 1}
	var txd [chainTxLenD]byte
	idd := buildChainTx(txd[:], 25, &cd, md, &rng)
	check("own set-D tx parses, 226 bytes, two outputs", txLen(txd[:]) == chainTxLenD && dsha(txd[:]) == idd && isChainTx(txd[:]) && txd[153] == 2 &&
		binary.LittleEndian.Uint64(txd[offValue:]) == 1000000-chainFee-dustValue && binary.LittleEndian.Uint64(txd[offDust:]) == dustValue &&
		cd.value == 1000000-chainFee-dustValue && cd.vout == 0, "")
	efd := chainTxEF(txd[:], md)
	backd, usedd := efToStd(efd, make([]byte, 0, 512))
	check("own set-D tx EF: +40 bytes, spends value + fee + the unspent output, converts back", len(efd) == chainTxLenD+40 &&
		binary.LittleEndian.Uint64(efd[159:]) == 1000000 && usedd == len(efd) && bytes.Equal(backd, txd[:]), "")
	gb, gu := efToStd(ef, make([]byte, 0, 512))
	check("real EF answer converts back to the real standard bytes", gu == len(ef) && txLen(ans) > 0 && bytes.Equal(gb, ans[:txLen(ans)]), "")
	cbx := buildCoinbase(258, 1, []txOut{{5000000000, p2pkh(1)}})
	check("own coinbase parses", txLen(cbx) == len(cbx), "")
	std, efx := buildTx(id, 0, 999978, p2pkh(0), []txOut{{1, p2pkh(5)}, {2, p2pkh(6)}}, &rng)
	check("own fan-out tx parses", txLen(std) == len(std) && len(efx) == len(std)+6+8+26, "")

	if fail > 0 {
		fmt.Printf("%d check(s) FAILED\n", fail)
		return 1
	}
	fmt.Println("all checks passed")
	return 0
}
