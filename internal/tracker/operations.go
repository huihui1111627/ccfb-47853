package tracker

import (
	"fmt"
	"math"
	"time"

	"forestprogress/internal/history"
	"forestprogress/internal/model"
)

// AddWork 是 worker 每处理完一批样地后的上报入口。
// 只有原子加法，无锁、无分配热点，查询和采样都不会阻塞它（需求 6）。
func (t *Tracker) AddWork(stageIdx int, plots, bytes int64) {
	if stageIdx < 0 || stageIdx >= len(t.stages) {
		return
	}
	st := t.stages[stageIdx]
	if plots > 0 {
		st.donePlots.add(plots)
		t.globalPlots.add(plots)
	}
	if bytes > 0 {
		st.doneBytes.add(bytes)
		t.globalBytes.add(bytes)
	}
}

// StartStage 标记阶段开始，并把停滞时限固定下来。
// 时限优先用配置值；否则按该阶段速度自动推导（慢阶段自然得到长时限，需求 5）。
func (t *Tracker) StartStage(idx int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.stages[idx]
	if st.state != "pending" {
		return
	}
	now := t.clk.Now()
	st.state = "running"
	st.startedAt = now
	st.lastProgressAt = now
	st.lastRateAt = now
	if st.cfg.StallTimeout > 0 {
		st.stallTimeout = st.cfg.StallTimeout
	} else {
		st.stallTimeout = st.autoTimeout(t.cfg.ReportInterval)
	}
	t.pushEventLocked("stage_start", st.cfg.Name,
		fmt.Sprintf("阶段开始，停滞判定时限 %s", st.stallTimeout.Round(time.Millisecond)))
}

func (st *stageState) autoTimeout(reportInterval time.Duration) time.Duration {
	k := st.cfg.StallTimeoutK
	if k <= 0 {
		k = autoStallK
	}
	parallel := st.cfg.Parallelism
	if parallel <= 0 {
		parallel = 1
	}
	// 期望吞吐（块/秒）= 单 worker 配置速度 × 并行度。
	// 用配置的稳态速度而不是瞬时 EWMA：瞬时速度受抖动影响会把时限压得过短，
	// 把“这一拍恰好零产出”误判成卡死。慢阶段配置速度低，自然得到更长时限。
	throughput := st.cfg.BaseSpeed * float64(parallel)
	if throughput <= 0 {
		return autoStallMax
	}
	perPlotSec := 1.0 / throughput
	d := time.Duration(k * perPlotSec * float64(time.Second))
	// 下限取 [1s, 5 个上报节拍] 的较大值，保证至少观察若干拍再下结论。
	minD := autoStallMin
	if tickFloor := time.Duration(autoStallMinTicks) * reportInterval; tickFloor > minD {
		minD = tickFloor
	}
	if d < minD {
		d = minD
	}
	if d > autoStallMax {
		d = autoStallMax
	}
	return d
}

// CompleteStage 标记阶段完成，阶段数口径在此跳变一次，且永不回落。
func (t *Tracker) CompleteStage(idx int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.stages[idx]
	if st.state == "done" {
		return
	}
	now := t.clk.Now()
	st.state = "done"
	st.finishedAt = now
	st.stageFraction = 1
	st.stalled = false
	// 若实际完成量与总量有尾差（未知总量阶段常见），对齐计数避免比例停在 0.99。
	if d := st.cfg.TotalPlots - st.donePlots.done.Load(); d > 0 {
		st.donePlots.add(d)
		t.globalPlots.add(d)
	}
	if d := st.cfg.TotalBytes - st.doneBytes.done.Load(); d > 0 {
		st.doneBytes.add(d)
		t.globalBytes.add(d)
	}
	t.globalStages.add(1)
	t.pushEventLocked("stage_done", st.cfg.Name,
		fmt.Sprintf("阶段完成，用时 %s", st.finishedAt.Sub(st.startedAt).Round(time.Millisecond)))
}

// Tick 是每个上报节拍执行一次的采样：更新吞吐、判定停滞、刷新 ETA、记录曲线。
func (t *Tracker) Tick(now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.finished {
		return
	}
	for _, st := range t.stages {
		if st.state != "running" {
			continue
		}
		curP := st.donePlots.done.Load()
		curB := st.doneBytes.done.Load()
		dp := curP - st.lastDonePlots
		db := curB - st.lastDoneBytes

		if !st.lastRateAt.IsZero() {
			if dt := now.Sub(st.lastRateAt).Seconds(); dt > 0 {
				instP := float64(dp) / dt
				instB := float64(db) / dt
				if !st.hasRate {
					st.speedPlots, st.speedBytes, st.hasRate = instP, instB, true
				} else {
					st.speedPlots = ewmaAlpha*instP + (1-ewmaAlpha)*st.speedPlots
					st.speedBytes = ewmaAlpha*instB + (1-ewmaAlpha)*st.speedBytes
				}
			}
		}
		st.lastRateAt, st.lastDonePlots, st.lastDoneBytes = now, curP, curB

		moved := dp > 0 || db > 0
		// 自然收尾豁免：剩余量已不足一个节拍的预期产出时，零产出是“快做完了”
		// 而不是卡死。预期产出按配置稳态速度 × 并行度 × 节拍时长估算。
		parallel := st.cfg.Parallelism
		if parallel <= 0 {
			parallel = 1
		}
		expectedPerTick := st.cfg.BaseSpeed * float64(parallel) * t.cfg.ReportInterval.Seconds()
		remaining := st.cfg.TotalPlots - curP
		tailWindingDown := remaining >= 0 && float64(remaining) <= expectedPerTick

		if moved {
			st.lastProgressAt = now
			st.zeroTicks = 0
			if st.stalled {
				st.stalled = false
				t.pushEventLocked("recover", st.cfg.Name, "进度恢复增长，解除停滞提示")
			}
		} else {
			st.zeroTicks++
		}
		// 停滞判定（需求 5），主条件是累计无进度超过该阶段时限；
		// 空节拍门槛只用来过滤“偶发一两拍零产出”的正常抖动，取
		// min(固定下限, 时限内拍数的一半)，保证显式短时限阶段不会因门槛过高漏判。
		ticksInTimeout := int(st.stallTimeout / t.cfg.ReportInterval)
		zeroThreshold := autoStallMinTicks
		if half := ticksInTimeout / 2; half > 0 && half < zeroThreshold {
			zeroThreshold = half
		}
		if !moved && !tailWindingDown && !st.stalled && !st.lastProgressAt.IsZero() &&
			now.Sub(st.lastProgressAt) >= st.stallTimeout &&
			st.zeroTicks >= zeroThreshold {
			st.stalled = true
			st.stallSince = st.lastProgressAt
			t.pushEventLocked("stall", st.cfg.Name,
				fmt.Sprintf("连续 %s 无进度（%d 个空节拍），超过该阶段时限 %s，判定为停滞",
					now.Sub(st.lastProgressAt).Round(time.Millisecond),
					st.zeroTicks, st.stallTimeout.Round(time.Millisecond)))
		}
	}

	t.computeETALocked(now)
	// 在写锁路径更新单调钳位缓存，保证查询路径只读不写、无数据竞争。
	t.updateDisplayClampsLocked()
	snap := t.buildSnapshotLocked(now)
	t.series = appendCompact(t.series, model.Point{T: now, Value: snap.Overall})
	t.etaSeries = appendCompact(t.etaSeries, model.Point{T: now,
		Value: float64(t.eta.RemainingMs) / 1000.0}) // 曲线统一用秒
	if t.onTick != nil {
		t.onTick(now, snap)
	}
}

// updateDisplayClampsLocked 重新计算综合进度并推进只增不减的显示缓存。
func (t *Tracker) updateDisplayClampsLocked() {
	var mainRaw, lowerRaw, upperRaw, knownWeight float64
	for _, st := range t.stages {
		fp := st.donePlots.fraction()
		mainRaw += st.cfg.Weight * fp
		upperRaw += st.cfg.Weight * fp
		if !st.cfg.UnknownTotal {
			lowerRaw += st.cfg.Weight * fp
			knownWeight += st.cfg.Weight
		}
	}
	if knownWeight > 0 {
		lowerRaw /= knownWeight
	}
	t.displayMain = math.Max(t.displayMain, clamp01(mainRaw))
	t.displayUpper = math.Max(t.displayUpper, clamp01(upperRaw))
	t.displayLower = math.Max(t.displayLower, clamp01(lowerRaw))
}

// Finish 在作业全部完成时调用。先落最后一个采样点，再停止异步协程（若有）。
func (t *Tracker) Finish() {
	now := t.clk.Now()
	t.Tick(now) // finished 仍为 false，这一拍会正常采样
	t.mu.Lock()
	t.finished = true
	t.mu.Unlock()
	t.Stop() // 同步模式下为空操作级别的清理，异步模式下停 loop
}

func (t *Tracker) computeETALocked(now time.Time) {
	var remain time.Duration
	speculative := false
	usedMeasuredRate := false

	for _, st := range t.stages {
		parallel := st.cfg.Parallelism
		if parallel <= 0 {
			parallel = 1
		}
		configSpeed := st.cfg.BaseSpeed * float64(parallel)
		switch st.state {
		case "running":
			remPlots := st.cfg.TotalPlots - st.donePlots.done.Load()
			if remPlots < 0 {
				remPlots = 0
			}
			// 有效速率：正常时用实测 EWMA；停滞/极慢时 EWMA 会趋近 0，
			// 直接除会得到天文数字的 ETA。这里给一个不低于配置稳态速度
			// 一个比例的地板，停滞期间回退到“按正常速度还需多久”，
			// 同时在置信度上打折，由停滞提示另行强调异常。
			effRate := st.speedPlots
			if configSpeed > 0 {
				floor := configSpeed * 0.25
				if effRate < floor {
					effRate = floor
				}
			}
			if effRate > 0 {
				usedMeasuredRate = true
				remain += time.Duration(float64(remPlots) / effRate * float64(time.Second))
			} else if configSpeed > 0 {
				remain += time.Duration(float64(remPlots) / configSpeed * float64(time.Second))
			}
			if st.cfg.UnknownTotal {
				speculative = true
			}
		case "pending":
			if configSpeed > 0 {
				remain += time.Duration(float64(st.cfg.TotalPlots) / configSpeed * float64(time.Second))
			}
			if st.cfg.UnknownTotal {
				speculative = true
			}
		}
	}

	method := "history" // 全部按配置/历史速度估算
	if usedMeasuredRate {
		method = "rate"
	}
	if speculative {
		method = "speculative"
	}

	// 置信度：已确认完成的工作越多越高；未知总量阶段存在时压一个上限。
	conf := 0.15 + 0.65*t.weightedLowerLocked() + 0.20*t.globalStages.rawFraction()
	if speculative {
		conf *= 0.7
	}
	t.eta = model.ETAInfo{
		RemainingMs: remain.Milliseconds(),
		ETA:         now.Add(remain),
		Method:      method,
		Confidence:  clamp01(conf),
	}
}

// weightedLowerLocked 只统计已知总量阶段的确认进度下界（按权重）。
func (t *Tracker) weightedLowerLocked() float64 {
	var acc, knownW float64
	for _, st := range t.stages {
		if st.cfg.UnknownTotal {
			continue
		}
		knownW += st.cfg.Weight
		acc += st.cfg.Weight * st.donePlots.fraction()
	}
	if knownW <= 0 {
		return 0
	}
	return acc / knownW
}

func appendCompact(s []model.Point, p model.Point) []model.Point {
	s = append(s, p)
	if len(s) <= seriesCap {
		return s
	}
	// 2:1 压缩：保留偶数下标，最旧的点先被合并，长期记忆仍在。
	out := make([]model.Point, 0, seriesCap/2+1)
	for i := 0; i < len(s); i += 2 {
		out = append(out, s[i])
	}
	return out
}

func (t *Tracker) pushEventLocked(kind, stage, msg string) {
	ev := model.Event{At: t.clk.Now(), Kind: kind, Stage: stage, Message: msg}
	t.events = append(t.events, ev)
	if len(t.events) > eventsCap {
		t.events = t.events[len(t.events)-eventsCap:]
	}
}

// ---------------------------------------------------------------- 结构变化

// AppendWork 在作业进行中追加新活（如补录样地），需求 3 的核心规则落地处。
// 先冻结变化前的显示比例，再给阶段与全局计数器重建信用量，
// 保证追加瞬间已报过的进度不下跌，之后新完成的工作继续正常推动比例上涨。
func (t *Tracker) AppendWork(stageIdx int, extraPlots, extraBytes int64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if stageIdx < 0 || stageIdx >= len(t.stages) {
		return fmt.Errorf("stage index %d out of range", stageIdx)
	}
	st := t.stages[stageIdx]

	oldStageP, oldStageB := st.donePlots.fraction(), st.doneBytes.fraction()
	oldGlobalP, oldGlobalB := t.globalPlots.fraction(), t.globalBytes.fraction()

	newStagePlots := st.cfg.TotalPlots + extraPlots
	newStageBytes := st.cfg.TotalBytes + extraBytes
	st.cfg.TotalPlots, st.cfg.TotalBytes = newStagePlots, newStageBytes
	st.donePlots.restructure(newStagePlots, oldStageP)
	st.doneBytes.restructure(newStageBytes, oldStageB)

	gp := t.globalPlots.total.Load() + extraPlots
	gb := t.globalBytes.total.Load() + extraBytes
	t.globalPlots.restructure(gp, oldGlobalP)
	t.globalBytes.restructure(gb, oldGlobalB)

	// 追加新活也是一次结构性进展信号，重置该阶段停滞计时，避免误判。
	st.lastProgressAt = t.clk.Now()
	if st.stalled {
		st.stalled = false
	}

	t.pushEventLocked("append", st.cfg.Name,
		fmt.Sprintf("追加补录 %d 块/%d 字节；总量调整为 %d 块，已报进度保持不下跌",
			extraPlots, extraBytes, gp))
	return nil
}

// CorrectTotal 修正阶段预估总量（工作量估错或未知总量阶段探明真实总量）。
// 同样走信用量重建：下调总量时裸比例可能跳升，这是“修正后如实反映”，
// 但信用量保证任何情况下显示值都不会低于上一次报出的值。
func (t *Tracker) CorrectTotal(stageIdx int, newPlots, newBytes int64) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if stageIdx < 0 || stageIdx >= len(t.stages) {
		return fmt.Errorf("stage index %d out of range", stageIdx)
	}
	st := t.stages[stageIdx]
	oldStageP, oldStageB := st.donePlots.fraction(), st.doneBytes.fraction()
	oldGlobalP, oldGlobalB := t.globalPlots.fraction(), t.globalBytes.fraction()

	deltaP := newPlots - st.cfg.TotalPlots
	deltaB := newBytes - st.cfg.TotalBytes
	st.cfg.TotalPlots, st.cfg.TotalBytes = newPlots, newBytes
	st.cfg.UnknownTotal = false // 探明后转为已知
	st.donePlots.restructure(newPlots, oldStageP)
	st.doneBytes.restructure(newBytes, oldStageB)
	t.globalPlots.restructure(t.globalPlots.total.Load()+deltaP, oldGlobalP)
	t.globalBytes.restructure(t.globalBytes.total.Load()+deltaB, oldGlobalB)

	// 总量结构性变化后重置停滞计时：修正本身就是一次“系统有进展”的信号，
	// 不能让探明前累计的零产出时间在探明后继续触发误判。
	now := t.clk.Now()
	st.lastProgressAt = now
	st.lastRateAt = now
	if st.stalled {
		st.stalled = false
		t.pushEventLocked("recover", st.cfg.Name, "总量修正，重置停滞计时")
	}

	t.pushEventLocked("correct", st.cfg.Name,
		fmt.Sprintf("总量修正为 %d 块/%d 字节，进度按新总量重算且不倒退", newPlots, newBytes))
	return nil
}

// AddStage 在作业中途加入一个全新阶段，权重新归一化，
// 三个全局口径的显示比例同样用信用量/钳位保护。
func (t *Tracker) AddStage(cfg model.StageConfig) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := &stageState{cfg: cfg, state: "pending"}
	st.donePlots.init(cfg.TotalPlots)
	st.doneBytes.init(cfg.TotalBytes)
	if cfg.Weight <= 0 {
		st.cfg.Weight = 1
	}

	oldGlobalP, oldGlobalB := t.globalPlots.fraction(), t.globalBytes.fraction()
	oldStageFrac := t.globalStages.fraction()

	t.stages = append(t.stages, st)
	t.normalizeWeights()

	t.globalPlots.restructure(t.globalPlots.total.Load()+cfg.TotalPlots, oldGlobalP)
	t.globalBytes.restructure(t.globalBytes.total.Load()+cfg.TotalBytes, oldGlobalB)
	t.globalStages.restructure(int64(len(t.stages)), oldStageFrac)

	t.cfg.Stages = append(t.cfg.Stages, cfg)
	t.pushEventLocked("stage_add", cfg.Name, "中途新增阶段，权重已重新归一化，历史进度保持不变")
	return nil
}

// ---------------------------------------------------------------- 快照查询

// Snapshot 拷贝出不可变快照。读锁内只做拷贝和轻量算术，
// 复杂计算在 Tick 里已完成，因此任意并发查询都不会拖慢作业（需求 6）。
func (t *Tracker) Snapshot() model.Snapshot {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.buildSnapshotLocked(t.clk.Now())
}

// 单调钳位用的显示缓存（仅在锁内更新）。
// 直接对加权综合值做 max 钳位：即使权重新归一化，也保证报出的综合进度不倒退。

func (t *Tracker) buildSnapshotLocked(now time.Time) model.Snapshot {
	snap := model.Snapshot{
		JobID:     t.cfg.JobID,
		JobName:   t.cfg.JobName,
		TakenAt:   now,
		StartedAt: t.startedAt,
		State:     "running",
	}

	var mainRaw, lowerRaw, upperRaw float64
	var knownWeight, totalWeight float64
	var totalDoneP, totalP, totalDoneB, totalB int64
	var stagesDone int
	unknownIncluded := false

	for i, st := range t.stages {
		totalWeight += st.cfg.Weight
		if !st.cfg.UnknownTotal {
			knownWeight += st.cfg.Weight
		} else {
			unknownIncluded = true
		}
		fp := st.donePlots.fraction()
		fb := st.doneBytes.fraction()
		mainRaw += st.cfg.Weight * fp
		upperRaw += st.cfg.Weight * fp // 未知阶段也按当前预估参与，构成推测上界
		if !st.cfg.UnknownTotal {
			lowerRaw += st.cfg.Weight * fp
		}
		if st.state == "done" {
			stagesDone++
		}
		totalDoneP += st.donePlots.done.Load()
		t.totalPlotsAgg(&totalP, st)
		totalDoneB += st.doneBytes.done.Load()
		totalB += st.cfg.TotalBytes

		ss := model.StageSnapshot{
			Index: i, Name: st.cfg.Name, State: st.state, Weight: st.cfg.Weight,
			UnknownTotal: st.cfg.UnknownTotal,
			DonePlots:    st.donePlots.done.Load(), TotalPlots: st.cfg.TotalPlots,
			DoneBytes: st.doneBytes.done.Load(), TotalBytes: st.cfg.TotalBytes,
			FractionPlots: fp, FractionBytes: fb, Estimated: st.cfg.UnknownTotal,
			FractionStage:    st.stageFraction,
			SpeedPlotsPerSec: st.speedPlots, SpeedBytesPerSec: st.speedBytes,
			StallTimeoutMs: st.stallTimeout.Milliseconds(), Stalled: st.stalled,
		}
		snap.Stages = append(snap.Stages, ss)
		if st.stalled {
			snap.StalledStages = append(snap.StalledStages, model.StallInfo{
				Stage: st.cfg.Name, Since: st.stallSince,
				ElapsedMs: now.Sub(st.stallSince).Milliseconds(),
				TimeoutMs: st.stallTimeout.Milliseconds(),
			})
		}
	}
	if knownWeight > 0 {
		lowerRaw /= knownWeight // 下界归一化到“已知部分内部”的完成度
	}

	snap.OverallPlots = t.globalPlots.fraction()
	snap.OverallBytes = t.globalBytes.fraction()
	snap.OverallStages = t.globalStages.fraction()

	// 综合值单调钳位：这里只读取在 Tick（写锁路径）里更新好的缓存，
	// 绝不在查询（读锁）路径写共享状态，否则并发 Snapshot 会数据竞争。
	mainRaw = clamp01(mainRaw)
	upperRaw = clamp01(upperRaw)
	lowerRaw = clamp01(lowerRaw)
	snap.Overall = math.Max(t.displayMain, mainRaw)
	snap.OverallLower = math.Max(t.displayLower, lowerRaw)
	snap.OverallUpper = math.Max(t.displayUpper, upperRaw)
	snap.UnknownIncluded = unknownIncluded

	snap.TotalDonePlots, snap.TotalPlots = totalDoneP, totalP
	snap.TotalDoneBytes, snap.TotalBytes = totalDoneB, totalB
	snap.StagesDone, snap.StagesTotal = stagesDone, len(t.stages)
	snap.KnownWeight, snap.TotalWeight = knownWeight, totalWeight
	snap.ETA = t.eta
	snap.Events = append([]model.Event(nil), t.events...)

	if t.finished {
		snap.State = "done"
	}
	t.fillDivergenceLocked(&snap)
	return snap
}

func (t *Tracker) totalPlotsAgg(acc *int64, st *stageState) {
	*acc += st.cfg.TotalPlots
}

func (t *Tracker) fillDivergenceLocked(snap *model.Snapshot) {
	d := model.DivergenceNote{
		PlotsFraction:  snap.OverallPlots,
		BytesFraction:  snap.OverallBytes,
		StagesFraction: snap.OverallStages,
	}
	gap := maxFloat(snap.OverallPlots, snap.OverallBytes, snap.OverallStages) -
		minFloat(snap.OverallPlots, snap.OverallBytes, snap.OverallStages)
	d.MaxGap = gap

	if gap < 0.03 {
		d.Reasons = append(d.Reasons, "三种口径基本一致，块大小均匀、阶段工作量分布平稳。")
	}
	if absFloat(snap.OverallBytes-snap.OverallPlots) >= 0.03 {
		d.Reasons = append(d.Reasons,
			"块口径与字节口径拉开差距：各阶段每块字节数不同，先做完小文件阶段会让字节口径领先，反之落后。")
	}
	if absFloat(snap.OverallStages-snap.OverallPlots) >= 0.03 {
		d.Reasons = append(d.Reasons,
			"阶段口径是阶梯式跳变（整阶段完成才 +1/N），块/字节口径连续增长，作业中段两者天然不一致，不代表进度异常。")
	}
	if snap.UnknownIncluded {
		d.Reasons = append(d.Reasons,
			"存在未知总量阶段：其块/字节分母是预估值，仅参与推测上界；确认下界只统计已知阶段。")
	}
	snap.Divergence = d
}

// Series / ETASeries 返回曲线拷贝。
func (t *Tracker) Series() []model.Point {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return append([]model.Point(nil), t.series...)
}

func (t *Tracker) ETASeries() []model.Point {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return append([]model.Point(nil), t.etaSeries...)
}

// StageRecords 导出供历史存档的阶段实际耗时记录。
func (t *Tracker) StageRecords() []history.StageRecord {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]history.StageRecord, 0, len(t.stages))
	for _, st := range t.stages {
		var dur time.Duration
		if !st.startedAt.IsZero() {
			end := st.finishedAt
			if end.IsZero() {
				end = t.clk.Now()
			}
			dur = end.Sub(st.startedAt)
		}
		// 同拍启动并完成（甚至 startedAt 未及记录）的阶段差值可能为 0，
		// 至少记一个上报节拍：既反映它占用过处理时间，也避免自动权重除零。
		if st.state == "done" && dur < t.cfg.ReportInterval {
			dur = t.cfg.ReportInterval
		}
		out = append(out, history.StageRecord{
			Name: st.cfg.Name, Duration: dur,
			TotalPlots: st.cfg.TotalPlots, DonePlots: st.donePlots.done.Load(),
			TotalBytes: st.cfg.TotalBytes, DoneBytes: st.doneBytes.done.Load(),
			UnknownWas: st.cfg.UnknownTotal,
		})
	}
	return out
}

func maxFloat(xs ...float64) float64 {
	m := xs[0]
	for _, x := range xs[1:] {
		if x > m {
			m = x
		}
	}
	return m
}
func minFloat(xs ...float64) float64 {
	m := xs[0]
	for _, x := range xs[1:] {
		if x < m {
			m = x
		}
	}
	return m
}
func absFloat(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}
