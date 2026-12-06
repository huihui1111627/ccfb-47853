package engine

import (
	"encoding/json"
	"os"
	"time"

	"forestprogress/internal/clock"
	"forestprogress/internal/model"
	"forestprogress/internal/tracker"
)

// EventKind 标识剧本里安排的中途事件类型。
type EventKind string

const (
	EvAppend    EventKind = "append"    // 追加补录样地
	EvCorrect   EventKind = "correct"   // 修正预估总量
	EvStall     EventKind = "stall"     // 注入停滞（坏文件卡死）
	EvAddStage  EventKind = "add_stage" // 中途加入新阶段
	EvInterrupt EventKind = "interrupt" // 进程中断（写 checkpoint 后退出）
)

// Event 是剧本中安排在“开工后某时刻”触发的确定性事件。
type Event struct {
	AtSec    float64           `json:"atSec"`
	Kind     EventKind         `json:"kind"`
	StageIdx int               `json:"stageIdx"`
	Plots    int64             `json:"bytes"` // 追加/修正的块数（修正时为新总量）
	Bytes    int64             `json:"-"`
	StallSec float64           `json:"stallSec"` // 停滞持续时长
	Stage    model.StageConfig `json:"stage"`    // add_stage 用
}

// StageRuntime 保存引擎视角的阶段运行态（真值藏在这里，不进 tracker）。
type StageRuntime struct {
	DonePlots int64
	DoneBytes int64
	// 未知总量阶段的真实总量，作业一开始就确定但对进度系统不可见。
	TrueTotal int64
	// stallUntil：该阶段在此时刻之前不产出任何工作。
	StallUntil time.Time
	Completed  bool
}

// Checkpoint 是中断续跑的持久化状态。
type Checkpoint struct {
	RunID        string         `json:"runId"`
	JobID        string         `json:"jobId"`
	ElapsedMs    int64          `json:"elapsedMs"`
	RNGState     uint64         `json:"rngState"`
	StageRuntime []StageRuntime `json:"stageRuntime"`
	// 未知阶段是否已经探明真实总量。
	Revealed []bool `json:"revealed"`
	// 已触发事件的下标，恢复后不重复触发。
	FiredEvents []int `json:"firedEvents"`
	// 新增阶段的配置（add_stage 触发后落盘）。
	ExtraStages []model.StageConfig `json:"extraStages"`
	OrigStages  int                 `json:"origStages"`
}

// Engine 驱动一次模拟作业。
type Engine struct {
	cfg      model.JobConfig
	tr       *tracker.Tracker
	clk      *clock.Sim
	rng      *rng
	step     time.Duration
	events   []Event
	rt       []StageRuntime
	revealed []bool
	fired    map[int]bool
	elapsed  time.Duration
	runID    string

	// wallDelay：演示模式下每个虚拟节拍额外睡眠的真实墙钟时间，
	// 让网页能观察到作业逐步推进。自测时为 0，全程几毫秒跑完。
	wallDelay time.Duration

	// WithCheckpoint 开启中断续跑：到达 atSec 时写 cpPath 并停止。
	interruptAt    time.Duration
	interrupted    bool
	interruptArmed bool
	cpPath         string
	origStages     int

	// Oracle 真值：每拍记录“真实剩余块数/字节数”，笨办法，仅供自测核对。
	oracle []OracleSample
}

// OracleSample 是某一时刻的真实剩余工作量与真实完成比例（上帝视角）。
type OracleSample struct {
	ElapsedSec   float64 `json:"elapsedSec"`
	TrueDone     int64   `json:"trueDonePlots"`
	TrueTotal    int64   `json:"trueTotalPlots"`
	TrueRemain   int64   `json:"trueRemainPlots"`
	TrueFraction float64 `json:"trueFraction"`
	TrueRemainB  int64   `json:"trueRemainBytes"`
}

// New 构建引擎。simStart 是虚拟时钟起点；step 是每拍推进的虚拟时间。
func New(cfg model.JobConfig, tr *tracker.Tracker, clk *clock.Sim,
	seed uint64, step time.Duration, events []Event, runID string) *Engine {
	e := &Engine{
		cfg: cfg, tr: tr, clk: clk, rng: newRNG(seed), step: step,
		events: events, runID: runID, fired: map[int]bool{},
	}
	for _, sc := range cfg.Stages {
		rt := StageRuntime{TrueTotal: sc.TotalPlots}
		if sc.UnknownTotal {
			// 真值对进度系统保密；这里用固定随机确定，模拟“跑完才知道”。
			rt.TrueTotal = int64(float64(sc.TotalPlots)*(0.8+e.rng.float64()*0.6)) + 50
		}
		e.rt = append(e.rt, rt)
		e.revealed = append(e.revealed, false)
	}
	e.origStages = len(cfg.Stages)
	return e
}

// WithCheckpoint 开启中断续跑：到达 atSec 时写 cpPath 并停止。
func (e *Engine) WithCheckpoint(path string, atSec float64) *Engine {
	e.cpPath = path
	e.interruptAt = time.Duration(atSec * float64(time.Second))
	return e
}

// ArmInterrupt 武装中断标记（等价于在 atSec 触发 EvInterrupt 事件）。
func (e *Engine) ArmInterrupt(atSec float64) *Engine {
	e.interruptAt = time.Duration(atSec * float64(time.Second))
	e.interruptArmed = true
	return e
}

// WithWallDelay 开启演示节流：每拍睡眠 d 的真实时间（不影响虚拟时钟与确定性）。
func (e *Engine) WithWallDelay(d time.Duration) *Engine {
	e.wallDelay = d
	return e
}

// Restore 从 checkpoint 恢复引擎与追踪器的内部计数。
func Restore(path string, cfg model.JobConfig, tr *tracker.Tracker,
	clk *clock.Sim, step time.Duration, events []Event) (*Engine, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cp Checkpoint
	if err := json.Unmarshal(b, &cp); err != nil {
		return nil, err
	}
	e := &Engine{
		cfg: cfg, tr: tr, clk: clk,
		rng: &rng{state: cp.RNGState}, step: step, events: events,
		runID: cp.RunID, elapsed: time.Duration(cp.ElapsedMs) * time.Millisecond,
		rt: cp.StageRuntime, revealed: cp.Revealed,
		fired: map[int]bool{}, cpPath: path, origStages: cp.OrigStages,
		// 恢复后的引擎不再武装中断（interruptArmed 默认 false），跑到底为止。
		interruptAt: time.Duration(cp.ElapsedMs) * time.Millisecond,
	}
	for _, idx := range cp.FiredEvents {
		e.fired[idx] = true
	}
	// 恢复追踪器计数与阶段状态（转成 tracker 本地结构，避免包循环）。
	trs := make([]tracker.StageRestore, len(cp.StageRuntime))
	for i, r := range cp.StageRuntime {
		trs[i] = tracker.StageRestore{
			DonePlots: r.DonePlots, DoneBytes: r.DoneBytes,
			TrueTotal: r.TrueTotal, Completed: r.Completed,
			Revealed: i < len(cp.Revealed) && cp.Revealed[i],
		}
	}
	tr.Restore(trs, cp.ExtraStages, e.elapsed)
	return e, nil
}

// Interrupted 报告本次运行是否因中断事件而停止（区别于正常跑完）。
func (e *Engine) Interrupted() bool { return e.interrupted }

// Oracle 返回真值采样序列（自测参照用）。
func (e *Engine) Oracle() []OracleSample { return e.oracle }

// Run 按拍推进直到全部阶段完成或触发中断。
// 采用“同步采样”：引擎每推进一个虚拟节拍就直接调用一次 tracker.Tick，
// 不依赖异步 ticker 协程。虚拟时钟下整个作业在几毫秒内跑完，异步协程
// 来不及消费节拍会导致采样时间跳跃、停滞判定错位；同步驱动保证
// 每个虚拟节拍恰好对应一次进度采样，时序完全确定。
func (e *Engine) Run() error {
	// 启动第一个阶段。
	e.tr.StartStage(0)

	for {
		// 1) 触发到达时刻的剧本事件。
		if err := e.fireEvents(); err != nil {
			return err
		}

		// 2) 推进虚拟时间一个节拍，并同步做一次进度采样（先采样后产出，
		//    记录的是该节拍起点的状态）。
		e.clk.Advance(e.step)
		e.elapsed += e.step
		e.tr.Tick(e.clk.Now())
		if e.wallDelay > 0 {
			time.Sleep(e.wallDelay) // 演示节流，仅作用于真实墙钟，不改变确定性结果
		}

		// 3) 每个运行中的阶段产出工作量。
		allDone := true
		for i := range e.rt {
			if e.rt[i].Completed {
				continue
			}
			allDone = false
			if e.clk.Now().Before(e.rt[i].StallUntil) {
				continue // 停滞窗口内零产出，模拟坏文件卡死
			}
			e.produce(i)
		}

		// 4) 记录 oracle 真值。
		e.sampleOracle()

		// 5) 中断事件已武装且到达 checkpoint 时刻：落盘并退出本轮。
		if e.interruptArmed && e.cpPath != "" && e.elapsed >= e.interruptAt {
			e.interrupted = true
			if err := e.writeCheckpoint(); err != nil {
				return err
			}
			return nil
		}

		if allDone {
			e.tr.Finish()
			if e.cpPath != "" {
				_ = os.Remove(e.cpPath) // 正常跑完后清理 checkpoint
			}
			return nil
		}
	}
}

// produce 模拟一个阶段一个节拍内 parallel 个 worker 的产出。
func (e *Engine) produce(idx int) {
	cfg := e.stageCfg(idx)
	parallel := cfg.Parallelism
	if parallel <= 0 {
		parallel = 1
	}
	// 未知总量阶段在完成 70% 预估量时“探明”真实总量并修正。
	if cfg.UnknownTotal && !e.revealed[idx] &&
		float64(e.rt[idx].DonePlots) >= 0.7*float64(cfg.TotalPlots) {
		e.revealUnknown(idx)
	}

	var plots int64
	for w := 0; w < parallel; w++ {
		// 固定 ±25% 速度抖动，剧本速度差异由 BaseSpeed 配置体现。
		rate := cfg.BaseSpeed * e.rng.jitter(0.25)
		plots += int64(rate*e.step.Seconds() + 0.5)
	}
	limit := e.rt[idx].TrueTotal - e.rt[idx].DonePlots
	if plots > limit {
		plots = limit
	}
	if plots <= 0 {
		// 本拍零产出（舍入），不代表停滞；只有连续超时才算。
		if e.rt[idx].DonePlots >= e.rt[idx].TrueTotal {
			e.complete(idx)
		}
		return
	}
	bytesPerPlot := cfg.BytesPerPlot
	if bytesPerPlot <= 0 {
		bytesPerPlot = 1
	}
	// 每块字节也带抖动，制造块口径与字节口径的天然差异。
	bytes := int64(float64(plots)*float64(bytesPerPlot)*e.rng.jitter(0.15) + 0.5)
	e.rt[idx].DonePlots += plots
	e.rt[idx].DoneBytes += bytes
	e.tr.AddWork(idx, plots, bytes)

	if e.rt[idx].DonePlots >= e.rt[idx].TrueTotal {
		e.complete(idx)
	}
}

func (e *Engine) complete(idx int) {
	if e.rt[idx].Completed {
		return
	}
	e.rt[idx].Completed = true
	e.tr.CompleteStage(idx)
	// 串行作业：当前阶段完成后立刻启动下一个未完成阶段。
	for j := range e.rt {
		if !e.rt[j].Completed {
			e.tr.StartStage(j)
			return
		}
	}
}

func (e *Engine) revealUnknown(idx int) {
	e.revealed[idx] = true
	trueTotal := e.rt[idx].TrueTotal
	bpp := e.stageCfg(idx).BytesPerPlot
	if bpp <= 0 {
		bpp = 1
	}
	_ = e.tr.CorrectTotal(idx, trueTotal, trueTotal*bpp)
}

func (e *Engine) stageCfg(idx int) model.StageConfig {
	if idx < len(e.cfg.Stages) {
		return e.cfg.Stages[idx]
	}
	return e.cfg.Stages[len(e.cfg.Stages)-1]
}
