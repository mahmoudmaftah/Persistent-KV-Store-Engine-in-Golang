package engine

// A Bloom filter answers "definitely absent" or "maybe present". Its last byte
// is the number of probes. With 10 bits per key the false-positive rate is
// about 1%, and each 4.8 bits more divide it by 10.
//
// A lookup of an absent key asks one filter per level, so the rates add up.
// The last level holds about 90% of the keys. Giving the few keys above it
// more bits costs little memory and makes their share of the sum negligible
// (the idea of Monkey, Dayan et al., SIGMOD 2017).
const (
	bloomBitsLastLevel = 10
	bloomBitsMax       = 20
)

// bloomBits returns the bits per key for a file that is written to a level
// with the given number of non-empty levels below it.
func bloomBits(levelsBelow int) int {
	return min(bloomBitsLastLevel+5*levelsBelow, bloomBitsMax)
}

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

func buildBloom(hashes []uint64, bitsPerKey int) []byte {
	probes := max(1, bitsPerKey*69/100) // the optimum is bits * ln 2
	f := make([]byte, (max(len(hashes)*bitsPerKey, 64)+7)/8, (max(len(hashes)*bitsPerKey, 64)+7)/8+1)
	bits := uint64(len(f)) * 8
	for _, h := range hashes {
		step := h>>32 | 1
		for range probes {
			f[h%bits/8] |= 1 << (h % bits % 8)
			h += step
		}
	}
	return append(f, byte(probes))
}

func bloomMayContain(f []byte, h uint64) bool {
	if len(f) < 2 {
		return true
	}
	probes := int(f[len(f)-1])
	f = f[:len(f)-1]
	bits := uint64(len(f)) * 8
	step := h>>32 | 1
	for range probes {
		if f[h%bits/8]&(1<<(h%bits%8)) == 0 {
			return false
		}
		h += step
	}
	return true
}
