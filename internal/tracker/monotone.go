package tracker

import "sync/atomic"

// monoCounter 是一个“显示比例保证不倒退”的计数器。
//
// 进度分母（总量）在两类时刻会变化：中途追加补录样地、未知总量阶段事后修正。
// 朴素地用 done/total 重算，追加瞬间比例会下跌，已经报过的进度就不可信了。
// 规则（对应需求 3）：结构变化前先记住旧比例 f，变化后用一个只增不减的
// 信用量 credit 把新的裸比例抬回 f：
//
//	displayed = done/newTotal + credit，credit = f - done/newTotal（且不小于 0）
//
// 之后新完成的工作让 done 继续增长，displayed 随之增长，credit 不变。
// done 用原子操作，worker 上报不需要拿追踪器的锁。
type monoCounter struct {
	done   atomic.Int64
	total  atomic.Int64
	credit float64 // 仅在 tracker.mu 写锁内访问
}

func (m *monoCounter) init(total int64) {
	m.total.Store(total)
}

func (m *monoCounter) add(done int64) int64 {
	if done == 0 {
		return m.done.Load()
	}
	return m.done.Add(done)
}

func (m *monoCounter) rawFraction() float64 {
	t := m.total.Load()
	if t <= 0 {
		return 0
	}
	f := float64(m.done.Load()) / float64(t)
	return clamp01(f)
}

// fraction 是对外显示的比例，永远落在 [0,1]。
func (m *monoCounter) fraction() float64 {
	return clamp01(m.rawFraction() + m.credit)
}

// restructure 在总量变化时重建信用量，保证显示比例不低于 oldDisplayed。
func (m *monoCounter) restructure(newTotal int64, oldDisplayed float64) {
	m.total.Store(newTotal)
	need := oldDisplayed - m.rawFraction()
	if need > 0 {
		m.credit += need
	}
	// 信用量本身也不允许为负而拉低历史显示。
	if m.credit < 0 {
		m.credit = 0
	}
}

func clamp01(x float64) float64 {
	if x < 0 {
		return 0
	}
	if x > 1 {
		return 1
	}
	return x
}
