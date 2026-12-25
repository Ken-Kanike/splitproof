package sim

// Rand is a small pseudo-random generator (SplitMix64). The simulator has its
// own so that a seed gives the same run on every machine and with every
// version of Go. It works on integers only, because floating-point results can
// differ in the last bit between processors.
type Rand struct{ state uint64 }

// NewRand returns a generator for the given seed.
func NewRand(seed uint64) *Rand { return &Rand{state: seed} }

// Uint64 returns 64 random bits.
func (r *Rand) Uint64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ z>>30) * 0xbf58476d1ce4e5b9
	z = (z ^ z>>27) * 0x94d049bb133111eb
	return z ^ z>>31
}

// Intn returns a number in [0, n). The slight bias towards small numbers does
// not matter for the small ranges used here.
func (r *Rand) Intn(n int) int { return int(r.Uint64() % uint64(n)) }

// Chance is true with the given probability in thousandths.
func (r *Rand) Chance(permille int) bool { return r.Intn(1000) < permille }

// Between returns a time in [lo, hi].
func (r *Rand) Between(lo, hi Time) Time {
	if hi <= lo {
		return lo
	}
	return lo + Time(r.Uint64()%uint64(hi-lo+1))
}

// Fork returns an independent generator. Giving each part of the simulation
// its own keeps a change in one part from shifting the choices of all others.
func (r *Rand) Fork() *Rand { return NewRand(r.Uint64()) }
