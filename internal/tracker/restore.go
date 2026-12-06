package tracker

import (
	"time"

	"forestprogress/internal/model"
)

// StageRestore 是续跑时灌回追踪器的单阶段状态（由引擎 checkpoint 转换而来，
// 放在 tracker 侧定义以避免 tracker→engine 的包循环）。
type StageRestore struct {
	DonePlots int64
	DoneBytes int64
	TrueTotal int64
	Completed bool
	Revealed  bool // 未知总量阶段中断前是否已探明真实总量
}

// Restore 在中断续跑时把 checkpoint 里的真实计数灌回追踪器。
// 恢复后阶段状态、吞吐平滑量重新建立；曲线从当前真实比例重新积累，
// 显示的进度不会低于中断点（计数是直接对齐而不是重算信用）。
func (t *Tracker) Restore(rt []StageRestore, extraStages []model.StageConfig, elapsed time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()

	// 先把中途新增的阶段补进追踪器（新进程的 Tracker 是按原始配置建的）。
	for _, sc := range extraStages {
		st := &stageState{cfg: sc, state: "pending"}
		st.donePlots.init(sc.TotalPlots)
		st.doneBytes.init(sc.TotalBytes)
		if sc.Weight <= 0 {
			st.cfg.Weight = 1
		}
		t.stages = append(t.stages, st)
		t.cfg.Stages = append(t.cfg.Stages, sc)
	}
	t.normalizeWeights()

	now := t.startedAt.Add(elapsed)
	for i, r := range rt {
		if i >= len(t.stages) {
			break
		}
		st := t.stages[i]
		// 未知总量阶段若中断前已探明，恢复为已知并对齐总量。
		if r.Revealed {
			st.cfg.UnknownTotal = false
			st.cfg.TotalPlots = r.TrueTotal
			bpp := st.cfg.BytesPerPlot
			if bpp <= 0 {
				bpp = 1
			}
			st.cfg.TotalBytes = r.TrueTotal * bpp
		}
		st.donePlots.init(st.cfg.TotalPlots)
		st.doneBytes.init(st.cfg.TotalBytes)
		st.donePlots.add(r.DonePlots)
		st.doneBytes.add(r.DoneBytes)
		st.lastDonePlots, st.lastDoneBytes = r.DonePlots, r.DoneBytes

		switch {
		case r.Completed:
			st.state = "done"
			st.stageFraction = 1
			st.finishedAt = now
			st.startedAt = t.startedAt
		default:
			// 未完成阶段一律视为运行中（串行作业，中断时至多一个在跑）。
			// 关键：把进度基准与速率基准都设到恢复时刻，恢复后到首个产出
			// 之间的空档不会被当成“零产出停滞”。
			st.state = "running"
			st.startedAt = t.startedAt
			st.lastProgressAt = now
			st.lastRateAt = now
			st.stalled = false
			if st.cfg.StallTimeout > 0 {
				st.stallTimeout = st.cfg.StallTimeout
			} else {
				st.stallTimeout = st.autoTimeout(t.cfg.ReportInterval)
			}
		}
	}

	// 用恢复后的真实计数重建全局总量，计数直接对齐中断点。
	var gp, gb int64
	var doneCount int64
	for _, st := range t.stages {
		gp += st.cfg.TotalPlots
		gb += st.cfg.TotalBytes
		if st.state == "done" {
			doneCount++
		}
	}
	t.globalPlots.init(gp)
	t.globalBytes.init(gb)
	t.globalStages.init(int64(len(t.stages)))
	for _, st := range t.stages {
		t.globalPlots.add(st.donePlots.done.Load())
		t.globalBytes.add(st.doneBytes.done.Load())
	}
	t.globalStages.add(doneCount)
	t.globalPlots.credit, t.globalBytes.credit, t.globalStages.credit = 0, 0, 0
	t.pushEventLocked("resume", "", "作业从中断 checkpoint 恢复，计数已对齐中断点")
}
