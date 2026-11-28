// Package bloom implements a space-efficient probabilistic set used by
// SSTables to skip disk reads for keys that are definitely absent.
package bloom

import (
	"encoding/binary"
	"errors"
	"hash/fnv"
	"math"
)

// Filter is a classic bloom filter using Kirsch–Mitzenmacher double hashing
// (k probes derived from two 64-bit hashes).
type Filter struct {
	bits []uint64
	m    uint64 // number of bits
	k    uint32 // number of probes
}

// New sizes a filter for n keys at the target false-positive rate.
func New(n int, fpRate float64) *Filter {
	if n < 1 {
		n = 1
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}
	m := math.Ceil(-float64(n) * math.Log(fpRate) / (math.Ln2 * math.Ln2))
	words := uint64(math.Ceil(m / 64))
	if words == 0 {
		words = 1
	}
	k := uint32(math.Round(float64(words*64) / float64(n) * math.Ln2))
	if k < 1 {
		k = 1
	}
	if k > 30 {
		k = 30
	}
	return &Filter{bits: make([]uint64, words), m: words * 64, k: k}
}

func mix(x uint64) uint64 { // splitmix64 finalizer
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// Hash returns the two base hashes for key. Exposed so writers can collect
// hashes while streaming keys and size the filter at the end.
func Hash(key []byte) (uint64, uint64) {
	h := fnv.New64a()
	h.Write(key)
	a := mix(h.Sum64())
	b := mix(a^0x9e3779b97f4a7c15) | 1
	return a, b
}

func (f *Filter) Add(key []byte) { f.AddHash(Hash(key)) }

func (f *Filter) AddHash(h1, h2 uint64) {
	for i := uint32(0); i < f.k; i++ {
		bit := (h1 + uint64(i)*h2) % f.m
		f.bits[bit>>6] |= 1 << (bit & 63)
	}
}

// MayContain returns false only if key was definitely never added.
func (f *Filter) MayContain(key []byte) bool {
	h1, h2 := Hash(key)
	for i := uint32(0); i < f.k; i++ {
		bit := (h1 + uint64(i)*h2) % f.m
		if f.bits[bit>>6]&(1<<(bit&63)) == 0 {
			return false
		}
	}
	return true
}

func (f *Filter) K() uint32    { return f.k }
func (f *Filter) Bits() uint64 { return f.m }

// Marshal encodes the filter as [k u32][words u64...].
func (f *Filter) Marshal() []byte {
	buf := make([]byte, 4+8*len(f.bits))
	binary.LittleEndian.PutUint32(buf, f.k)
	for i, w := range f.bits {
		binary.LittleEndian.PutUint64(buf[4+8*i:], w)
	}
	return buf
}

func Unmarshal(b []byte) (*Filter, error) {
	if len(b) < 12 || (len(b)-4)%8 != 0 {
		return nil, errors.New("bloom: malformed filter")
	}
	f := &Filter{k: binary.LittleEndian.Uint32(b)}
	n := (len(b) - 4) / 8
	f.bits = make([]uint64, n)
	for i := range f.bits {
		f.bits[i] = binary.LittleEndian.Uint64(b[4+8*i:])
	}
	f.m = uint64(n) * 64
	if f.k == 0 || f.k > 30 {
		return nil, errors.New("bloom: bad probe count")
	}
	return f, nil
}
