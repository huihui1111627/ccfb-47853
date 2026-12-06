// Package clock 抽象时间源，让模拟作业可以用虚拟时钟确定性地快速跑完，
// 而真实服务用墙上时钟。引擎、追踪器、停滞检测、预估全部只依赖这个接口，
// 因此自测里可以把几小时的作业压缩到几毫秒复现。
package clock

import (
	"sync"
	"time"
)

// Clock 是作业运行期使用的最小时间接口。
type Clock interface {
	Now() time.Time
	// NewTicker 返回一个按固定周期投递的节拍器。Stop 后通道会被关闭。
	NewTicker(d time.Duration) *Ticker
}

// Ticker 屏蔽 time.Ticker，使虚拟时钟也能产生节拍。
type Ticker struct {
	C      <-chan time.Time
	stopFn func()
}

func (t *Ticker) Stop() {
	if t.stopFn != nil {
		t.stopFn()
	}
}

// ---------------------------------------------------------------- 真实时钟

type realClock struct{}

// Real 返回墙上时钟，真实作业进程使用。
func Real() Clock { return realClock{} }

func (realClock) Now() time.Time { return time.Now() }

func (realClock) NewTicker(d time.Duration) *Ticker {
	tt := time.NewTicker(d)
	return &Ticker{C: tt.C, stopFn: tt.Stop}
}

// ---------------------------------------------------------------- 虚拟时钟

// Sim 是确定性的手动推进时钟。推进时会向所有已注册节拍器投递节拍，
// 投递是非阻塞的（节拍通道带缓冲、且节拍器消费方每次推进都会排空），
// 因此不会出现“推进卡住”或“丢节拍导致停滞检测失效”的问题。
type Sim struct {
	mu      sync.Mutex
	now     time.Time
	tickers map[int]*simTicker
	nextID  int
}

type simTicker struct {
	mu     sync.Mutex
	ch     chan time.Time
	period time.Duration
	next   time.Time
	alive  bool
}

// NewSim 创建虚拟时钟，起点固定，保证自测可复现。
func NewSim(start time.Time) *Sim {
	return &Sim{now: start, tickers: map[int]*simTicker{}}
}

func (s *Sim) Now() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.now
}

func (s *Sim) NewTicker(d time.Duration) *Ticker {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := s.nextID
	s.nextID++
	st := &simTicker{
		// 缓冲 2：同一推进步内最多投递一次，消费协程每步都会排空，不会堆积。
		// next 设为起点：第一次 Advance 即触发，保证作业的第一拍就有采样。
		ch:     make(chan time.Time, 2),
		period: d,
		next:   s.now,
		alive:  true,
	}
	s.tickers[id] = st
	return &Ticker{
		C: st.ch,
		stopFn: func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if t, ok := s.tickers[id]; ok && t.alive {
				t.alive = false
				close(t.ch)
				delete(s.tickers, id)
			}
		},
	}
}

// Advance 把虚拟时钟向前推进 d，并对所有到期节拍器各投递一次节拍。
// 节拍时间戳就是推进后的当前时刻，保证事件顺序确定。
func (s *Sim) Advance(d time.Duration) {
	s.mu.Lock()
	s.now = s.now.Add(d)
	now := s.now
	fired := make([]*simTicker, 0)
	for _, t := range s.tickers {
		if !t.alive {
			continue
		}
		if !now.Before(t.next) {
			fired = append(fired, t)
			// 大步推进时节拍不补发中间周期，只对齐到当前时刻，
			// 调用方（引擎）每一步本身就会处理整个步长内的工作量。
			t.next = now.Add(t.period)
		}
	}
	s.mu.Unlock()
	for _, t := range fired {
		select {
		case t.ch <- now:
		default: // 消费方来不及取走时跳过，避免死锁；自测步长与节拍周期一致，不会发生
		}
	}
}
