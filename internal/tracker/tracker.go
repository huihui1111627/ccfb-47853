// Package tracker 是整个模块的核心：维护各阶段与整体进度、保证进度不倒退、
// 检测停滞、预估剩余时间，并以不可变快照对外提供查询。
//
// 并发模型（对应需求 6）：
//   - worker 上报只调用 AddWork，内部是原子加法，不拿任何互斥锁；
//   - 上报协程按 ReportInterval 节拍调 Tick，在锁内做采样、停滞判定、ETA；
//   - 查询协程调 Snapshot()，拿读锁拷贝出一个不可变值对象后立即释放。
//
// 上报频率与查询频率完全独立：查询再频繁也只会读到快照，不会阻塞 worker，
// 也不会触发额外计算（ETA/停滞都在 Tick 里算好缓存着）。
package tracker

import (
	"sync"
	"time"

	"forestprogress/internal/clock"
	"forestprogress/internal/model"
)

// 自动停滞时限的边界，防止把正常慢阶段误判成卡死（需求 5）。
const (
	autoStallMinTicks = 15 // 连续 15 个空节拍才判停滞，主判定条件
	autoStallMin      = 2 * time.Second
	autoStallMax      = 30 * time.Minute
	autoStallK        = 60.0 // timeout ≈ K × 单块平均耗时 / 并行度
	ewmaAlpha         = 0.35 // 吞吐平滑系数
	seriesCap         = 8000 // ETA/进度时序环形容量，满了按 2:1 压缩
	eventsCap         = 200
)

type stageState struct {
	cfg model.StageConfig

	state string // pending|running|done

	donePlots monoCounter
	doneBytes monoCounter

	startedAt  time.Time
	finishedAt time.Time

	// 平滑后的实测吞吐（每秒）。
	speedPlots    float64
	speedBytes    float64
	lastDonePlots int64
	lastDoneBytes int64
	lastRateAt    time.Time
	hasRate       bool

	stallTimeout   time.Duration // 实际生效的判定时限
	stalled        bool
	stallSince     time.Time
	lastProgressAt time.Time // 任一计数最后一次增长的时刻
	zeroTicks      int       // 连续零产出节拍数，停滞判定的第二条件

	// 已完成阶段口径的信用（阶段一旦完成置 1，永不回落）。
	stageFraction float64
}

// Tracker 跟踪单个作业。
type Tracker struct {
	mu    sync.RWMutex
	clk   clock.Clock
	cfg   model.JobConfig
	runID string
	host  string

	stages []*stageState

	// 三个口径的全局计数器（含信用量，保证单调）。
	globalPlots  monoCounter
	globalBytes  monoCounter
	globalStages monoCounter // total=阶段数，done=完成阶段数，无追加场景的信用恒为 0

	startedAt time.Time
	finished  bool

	// 综合进度的单调显示缓存：每拍用 max 钳位，保证对外曲线绝不向下走。
	displayMain, displayLower, displayUpper float64

	eta       model.ETAInfo
	series    []model.Point // 整体进度时序（供本作业页面画曲线）
	etaSeries []model.Point // 预估剩余秒数时序
	events    []model.Event

	reportTick *clock.Ticker
	async      bool
	startOnce  sync.Once
	stopOnce   sync.Once
	stopCh     chan struct{}
	doneCh     chan struct{}

	// 每次采样回调（引擎用来同步写 oracle 真值、存档曲线）。
	// 快照在锁内构建后直接传入，回调禁止再调用 Snapshot，避免锁重入。
	onTick func(now time.Time, snap model.Snapshot)
}

// Option 用于注入可选依赖。
type Option func(*Tracker)

func WithHost(h string) Option { return func(t *Tracker) { t.host = h } }
func WithOnTick(f func(time.Time, model.Snapshot)) Option {
	return func(t *Tracker) { t.onTick = f }
}

// New 按配置构建 Tracker。autoWeights 非空时启用“按上一次实际耗时自动定权重”。
func New(clk clock.Clock, cfg model.JobConfig, runID string, autoWeights []time.Duration, opts ...Option) *Tracker {
	t := &Tracker{
		clk:       clk,
		cfg:       cfg,
		runID:     runID,
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
		startedAt: clk.Now(),
	}
	for _, o := range opts {
		o(t)
	}

	var totalManualW float64
	for _, s := range cfg.Stages {
		totalManualW += s.Weight
	}
	for i, sc := range cfg.Stages {
		st := &stageState{cfg: sc, state: "pending"}
		st.donePlots.init(sc.TotalPlots)
		st.doneBytes.init(sc.TotalBytes)
		// 权重归一化。自动模式优先用上次耗时，缺失的阶段回退到手动权重/均权。
		var w float64
		if cfg.WeightsAuto && autoWeights != nil && i < len(autoWeights) && autoWeights[i] > 0 {
			w = float64(autoWeights[i])
		} else if sc.Weight > 0 {
			w = sc.Weight
		} else {
			w = 1
		}
		st.cfg.Weight = w
		t.stages = append(t.stages, st)
	}
	t.normalizeWeights()

	// 全局总量初值 = 各阶段预估之和。
	var gp, gb int64
	for _, st := range t.stages {
		gp += st.cfg.TotalPlots
		gb += st.cfg.TotalBytes
	}
	t.globalPlots.init(gp)
	t.globalBytes.init(gb)
	t.globalStages.init(int64(len(t.stages)))

	if cfg.WeightsAuto && autoWeights != nil {
		t.pushEventLocked("weights", "", "权重按上一次各阶段实际耗时自动标定")
	}
	return t
}

func (t *Tracker) normalizeWeights() {
	var sum float64
	for _, st := range t.stages {
		sum += st.cfg.Weight
	}
	if sum <= 0 {
		sum = 1
	}
	for _, st := range t.stages {
		st.cfg.Weight /= sum
	}
}

// RunID / Config 访问器。
func (t *Tracker) RunID() string { return t.runID }

// Finished 报告作业是否已结束。
func (t *Tracker) Finished() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.finished
}

// StageCount 返回阶段数（中途 AddStage 后会增加）。
func (t *Tracker) StageCount() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.stages)
}

// SetOnTick 注入每拍采样回调（引擎/自测用来同步存档或核对）。
// 回调收到的是锁内构建好的快照，不能再调用 Snapshot。
func (t *Tracker) SetOnTick(f func(time.Time, model.Snapshot)) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.onTick = f
}
func (t *Tracker) Config() model.JobConfig {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.cfg
}

// Start 打开上报节拍协程（实时服务用），幂等：重复调用不会产生多个 loop。
// 模拟引擎走同步 Tick，不调用 Start。
func (t *Tracker) Start() {
	t.startOnce.Do(func() {
		d := t.cfg.ReportInterval
		if d <= 0 {
			d = time.Second
		}
		t.reportTick = t.clk.NewTicker(d)
		t.async = true
		go t.loop()
	})
}

func (t *Tracker) loop() {
	defer close(t.doneCh)
	for {
		select {
		case <-t.stopCh:
			return
		case now, ok := <-t.reportTick.C:
			if !ok {
				return
			}
			t.Tick(now)
		}
	}
}

// Stop 停止上报协程（作业结束或中断时调用），幂等可重复调用。
// 同步模式下没有 loop，直接关闭 stopCh 且不等待 doneCh。
func (t *Tracker) Stop() {
	t.stopOnce.Do(func() {
		if t.reportTick != nil {
			t.reportTick.Stop()
		}
		close(t.stopCh)
	})
	if t.async {
		<-t.doneCh // 仅异步模式有 loop 在关闭 doneCh
	}
}
