package engine

// A Bloom filter answers "definitely absent" or "maybe present". With 10 bits
// per key and 7 probes the false-positive rate is about 1%.
const (
	bloomBitsPerKey = 10
	bloomProbes     = 7
)

// bloomHash is FNV-1a followed by a finalizer that spreads the entropy over
// all 64 bits, because the two halves are used as independent hashes.
func bloomHash(key []byte) uint64 {
	h := uint64(14695981039346656037)
	for _, c := range key {
		h = (h ^ uint64(c)) * 1099511628211
	}
	h = (h ^ h>>30) * 0xbf58476d1ce4e5b9
	h = (h ^ h>>27) * 0x94d049bb133111eb
	return h ^ h>>31
}

func buildBloom(hashes []uint64) []byte {
	f := make([]byte, (max(len(hashes)*bloomBitsPerKey, 64)+7)/8)
	bits := uint64(len(f)) * 8
	for _, h := range hashes {
		step := h>>32 | 1
		for range bloomProbes {
			f[h%bits/8] |= 1 << (h % bits % 8)
			h += step
		}
	}
	return f
}

func bloomMayContain(f []byte, h uint64) bool {
	bits := uint64(len(f)) * 8
	if bits == 0 {
		return true
	}
	step := h>>32 | 1
	for range bloomProbes {
		if f[h%bits/8]&(1<<(h%bits%8)) == 0 {
			return false
		}
		h += step
	}
	return true
}
