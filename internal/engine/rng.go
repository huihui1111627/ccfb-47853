// Package engine 用可配速度的模拟工作负载代替真实的每木检尺作业，
// 并驱动 tracker。所有随机量都来自固定种子的确定性 RNG，
// 因此同一个剧本在任何机器上跑出的时序完全一致，自测可复现。
package engine

// rng 是固定种子的 xorshift64* 伪随机源（不依赖全局 rand，避免并发与版本差异）。
type rng struct {
	state uint64
}

func newRNG(seed uint64) *rng {
	if seed == 0 {
		seed = 0x9E3779B97F4A7C15
	}
	return &rng{state: seed}
}

func (r *rng) next() uint64 {
	x := r.state
	x ^= x >> 12
	x ^= x << 25
	x ^= x >> 27
	r.state = x
	return x * 0x2545F4914F6CDD1D
}

// float64 返回 [0,1) 的伪随机浮点数。
func (r *rng) float64() float64 {
	return float64(r.next()>>11) / float64(uint64(1)<<53)
}

// intn 返回 [0,n) 的伪随机整数，n 必须为正。
func (r *rng) intn(n int) int {
	if n <= 0 {
		return 0
	}
	return int(r.next() % uint64(n))
}

// jitter 返回 1±amp 范围内的速度抖动因子，例如 amp=0.2 → [0.8,1.2)。
func (r *rng) jitter(amp float64) float64 {
	return 1 + (r.float64()*2-1)*amp
}
