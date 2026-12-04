package datasource

// rallyRandom reproduces CPython Random for a nonnegative 32-bit integer seed.
// Rally's fixed query sample depends on both its seeding and 53-bit draws.
type rallyRandom struct {
	state [624]uint32
	index int
}

func newRallyRandom(seed uint32) *rallyRandom {
	r := &rallyRandom{index: 624}
	r.state[0] = 19650218
	for i := 1; i < len(r.state); i++ {
		prev := r.state[i-1]
		r.state[i] = 1812433253*(prev^(prev>>30)) + uint32(i)
	}
	i := 1
	mix := func(multiplier uint32) uint32 {
		prev := r.state[i-1]
		return r.state[i] ^ ((prev ^ (prev >> 30)) * multiplier)
	}
	advance := func() {
		i++
		if i == len(r.state) {
			r.state[0] = r.state[len(r.state)-1]
			i = 1
		}
	}
	for range r.state {
		r.state[i] = mix(1664525) + seed
		advance()
	}
	for range len(r.state) - 1 {
		r.state[i] = mix(1566083941) - uint32(i)
		advance()
	}
	r.state[0] = 1 << 31
	return r
}

func (r *rallyRandom) uint32() uint32 {
	if r.index == len(r.state) {
		for i := range r.state {
			y := (r.state[i] & 0x80000000) | (r.state[(i+1)%624] & 0x7fffffff)
			r.state[i] = r.state[(i+397)%624] ^ (y >> 1)
			if y&1 != 0 {
				r.state[i] ^= 0x9908b0df
			}
		}
		r.index = 0
	}
	y := r.state[r.index]
	r.index++
	y ^= y >> 11
	y ^= (y << 7) & 0x9d2c5680
	y ^= (y << 15) & 0xefc60000
	return y ^ (y >> 18)
}

func (r *rallyRandom) float64() float64 {
	hi, lo := r.uint32()>>5, r.uint32()>>6
	return (float64(hi)*(1<<26) + float64(lo)) / (1 << 53)
}
