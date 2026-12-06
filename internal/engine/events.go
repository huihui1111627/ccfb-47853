package engine

import (
	"encoding/json"
	"os"
	"time"

	"forestprogress/internal/model"
)

// fireEvents 处理所有到达计划时刻、且尚未触发的剧本事件。
func (e *Engine) fireEvents() error {
	nowSec := e.elapsed.Seconds()
	for i, ev := range e.events {
		if e.fired[i] || nowSec+1e-9 < ev.AtSec {
			continue
		}
		e.fired[i] = true
		switch ev.Kind {
		case EvAppend:
			if err := e.applyAppend(ev); err != nil {
				return err
			}
		case EvCorrect:
			bpp := e.stageCfg(ev.StageIdx).BytesPerPlot
			if bpp <= 0 {
				bpp = 1
			}
			if err := e.tr.CorrectTotal(ev.StageIdx, ev.Plots, ev.Plots*bpp); err != nil {
				return err
			}
			e.rt[ev.StageIdx].TrueTotal = ev.Plots
		case EvStall:
			e.rt[ev.StageIdx].StallUntil = e.clk.Now().Add(
				time.Duration(ev.StallSec * float64(time.Second)))
		case EvAddStage:
			if err := e.applyAddStage(ev); err != nil {
				return err
			}
		case EvInterrupt:
			// 事件只负责“到点武装中断标记”，真正的 checkpoint 在 Run 循环里、
			// 当前节拍工作量结算后执行，保证中断点计数完整。
			e.interruptArmed = true
		}
	}
	return nil
}

func (e *Engine) applyAppend(ev Event) error {
	if ev.StageIdx >= len(e.rt) {
		return nil
	}
	bpp := e.stageCfg(ev.StageIdx).BytesPerPlot
	if bpp <= 0 {
		bpp = 1
	}
	bytes := ev.Bytes
	if bytes == 0 {
		bytes = ev.Plots * bpp
	}
	if err := e.tr.AppendWork(ev.StageIdx, ev.Plots, bytes); err != nil {
		return err
	}
	// 真值同步增加：补录的样地也是要真干的活。
	e.rt[ev.StageIdx].TrueTotal += ev.Plots
	return nil
}

func (e *Engine) applyAddStage(ev Event) error {
	if err := e.tr.AddStage(ev.Stage); err != nil {
		return err
	}
	e.cfg.Stages = append(e.cfg.Stages, ev.Stage)
	e.rt = append(e.rt, StageRuntime{TrueTotal: ev.Stage.TotalPlots})
	e.revealed = append(e.revealed, false)
	return nil
}

// sampleOracle 用最笨但绝对诚实的办法记录真实剩余工作量：
// 直接遍历引擎藏着的每个阶段真值做加总，不经过任何预估逻辑。
func (e *Engine) sampleOracle() {
	var done, total, remain int64
	var remainBytes int64
	for i, rt := range e.rt {
		done += rt.DonePlots
		total += rt.TrueTotal
		remain += rt.TrueTotal - rt.DonePlots
		cfg := e.stageCfg(i)
		bpp := cfg.BytesPerPlot
		if bpp <= 0 {
			bpp = 1
		}
		trueTotalBytes := rt.TrueTotal * bpp
		remainBytes += trueTotalBytes - rt.DoneBytes
	}
	frac := 0.0
	if total > 0 {
		frac = float64(done) / float64(total)
	}
	e.oracle = append(e.oracle, OracleSample{
		ElapsedSec:   e.elapsed.Seconds(),
		TrueDone:     done,
		TrueTotal:    total,
		TrueRemain:   remain,
		TrueFraction: frac,
		TrueRemainB:  remainBytes,
	})
}

// writeCheckpoint 落盘中断状态，供下次同 RunID 续跑。
func (e *Engine) writeCheckpoint() error {
	cp := Checkpoint{
		RunID: e.runID, JobID: e.cfg.JobID,
		ElapsedMs:    e.elapsed.Milliseconds(),
		RNGState:     e.rng.state,
		StageRuntime: e.rt,
		Revealed:     e.revealed,
		OrigStages:   e.origStages,
		ExtraStages:  e.cfg.Stages[e.origStages:],
	}
	for i := range e.events {
		if e.fired[i] {
			cp.FiredEvents = append(cp.FiredEvents, i)
		}
	}
	b, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return err
	}
	tmp := e.cpPath + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, e.cpPath)
}

var _ = model.MetricPlots // 保持 model 引用，供后续扩展
