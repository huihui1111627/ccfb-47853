// Package selftest 跑固定种子剧本，用“全程记录真实剩余工作量”的 oracle 做参照，
// 核对三件事：进度从不倒退、停滞判定无误判无漏判、预估完成时刻偏差随时间收敛。
// 结果同时打印到控制台并写 JSON，供 README 引用实测数字。
package selftest

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"forestprogress/internal/clock"
	"forestprogress/internal/engine"
	"forestprogress/internal/history"
	"forestprogress/internal/model"
	"forestprogress/internal/scenarios"
	"forestprogress/internal/tracker"
)

const (
	virtualStep = 200 * time.Millisecond // 引擎每拍推进的虚拟时间
	startTime   = "2026-12-07T08:00:00Z"
)

// ETAErr 是一个时间桶内的预估误差统计。
type ETAErr struct {
	ProgressBucket string  `json:"progressBucket"` // 如 0-20%
	MAESec         float64 `json:"maeSec"`
	BiasSec        float64 `json:"biasSec"` // 正=偏保守(估长)，负=偏乐观
	Samples        int     `json:"samples"`
}

// ScenarioReport 是单个剧本的自测结论。
type ScenarioReport struct {
	Key            string             `json:"key"`
	Title          string             `json:"title"`
	VirtualDurSec  float64            `json:"virtualDurationSec"`
	OracleSamples  int                `json:"oracleSamples"`
	Monotonic      MonotonicReport    `json:"monotonic"`
	Stall          StallReport        `json:"stall"`
	ETAErrors      []ETAErr           `json:"etaErrors"`
	FinalSnap      model.Snapshot     `json:"finalSnapshot"`
	HistoryRun     *history.RunRecord `json:"historyRun,omitempty"`
	Passed         bool               `json:"passed"`
	FailureReasons []string           `json:"failureReasons,omitempty"`
}

type MonotonicReport struct {
	MainRegressions  int `json:"mainRegressions"`
	LowerRegressions int `json:"lowerRegressions"`
	UpperRegressions int `json:"upperRegressions"`
	PlotsRegressions int `json:"plotsRegressions"`
	BytesRegressions int `json:"bytesRegressions"`
	StageRegressions int `json:"stageRegressions"`
	// 追加/修正事件前后的进度差（应 >=0）。
	AppendDips int `json:"appendDips"`
}

type StallReport struct {
	Injected       bool    `json:"injected"`
	Detected       bool    `json:"detected"`
	FalsePositives int     `json:"falsePositives"`
	DetectDelaySec float64 `json:"detectDelaySec"`
	Recovered      bool    `json:"recovered"`
}

// Report 是全部剧本的汇总。
type Report struct {
	GeneratedAt string           `json:"generatedAt"`
	Scenarios   []ScenarioReport `json:"scenarios"`
	AllPassed   bool             `json:"allPassed"`
}

type runner struct {
	hist *history.Store
}

// Run 执行全部剧本并返回汇总报告。
func Run(historyDir, outPath string) (*Report, error) {
	hist, err := history.NewStore(historyDir)
	if err != nil {
		return nil, err
	}
	r := &runner{hist: hist}
	rep := &Report{GeneratedAt: startTime, AllPassed: true}

	for _, sc := range scenarios.All() {
		sr, err := r.runOne(sc)
		if err != nil {
			return nil, fmt.Errorf("scenario %s: %w", sc.Key, err)
		}
		rep.Scenarios = append(rep.Scenarios, sr)
		if !sr.Passed {
			rep.AllPassed = false
		}
	}
	if err := writeJSON(outPath, rep); err != nil {
		return nil, err
	}
	return rep, nil
}

func (r *runner) runOne(sc scenarios.Scenario) (ScenarioReport, error) {
	start, _ := time.Parse(time.RFC3339, startTime)
	clk := clock.NewSim(start)
	runID := fmt.Sprintf("%s-%d", sc.Key, 1)
	tr := tracker.New(clk, sc.Cfg, runID, nil, tracker.WithHost("selftest"))
	cpPath := filepath.Join(filepath.Dir(r.hist.Dir()), "cp", sc.Key+".json")
	_ = os.MkdirAll(filepath.Dir(cpPath), 0o755)

	// 用 onTick 回调收集每拍快照做核对（查询动作，不触碰引擎真值）。
	var snaps []model.Snapshot
	tr.SetOnTick(func(_ time.Time, snap model.Snapshot) { snaps = append(snaps, snap) })

	eng := engine.New(sc.Cfg, tr, clk, fixedSeed(sc.Key), virtualStep, sc.Events, runID)
	if sc.InterruptAtSec > 0 {
		eng.WithCheckpoint(cpPath, sc.InterruptAtSec)
		eng.ArmInterrupt(sc.InterruptAtSec)
	}
	if err := eng.Run(); err != nil {
		return ScenarioReport{}, err
	}

	// 中断续跑：用新时钟、新 tracker 从 checkpoint 恢复后继续跑完。
	if sc.InterruptAtSec > 0 && eng.Interrupted() {
		clk2 := clock.NewSim(clk.Now())
		tr2 := tracker.New(clk2, sc.Cfg, runID, nil, tracker.WithHost("selftest"))
		var snaps2 []model.Snapshot
		tr2.SetOnTick(func(_ time.Time, snap model.Snapshot) { snaps2 = append(snaps2, snap) })
		eng2, err := engine.Restore(cpPath, sc.Cfg, tr2, clk2, virtualStep, sc.Events)
		if err != nil {
			return ScenarioReport{}, err
		}
		if err := eng2.Run(); err != nil {
			return ScenarioReport{}, err
		}
		// 拼接两段快照，单调性核对跨中断进行。
		snaps = append(snaps, snaps2...)
		return r.finalize(sc, eng2, tr2, snaps, true)
	}

	return r.finalize(sc, eng, tr, snaps, false)
}

func (r *runner) finalize(sc scenarios.Scenario, eng *engine.Engine,
	tr *tracker.Tracker, snaps []model.Snapshot, resumed bool) (ScenarioReport, error) {
	sr := ScenarioReport{Key: sc.Key, Title: sc.Title, Passed: true}
	oracle := eng.Oracle()
	sr.OracleSamples = len(oracle)
	if len(oracle) > 0 {
		sr.VirtualDurSec = oracle[len(oracle)-1].ElapsedSec
	}

	sr.Monotonic = checkMonotonic(snaps)
	sr.Stall = checkStall(sc, snaps)
	sr.ETAErrors = checkETAConvergence(snaps, oracle)
	sr.FinalSnap = tr.Snapshot()

	// 落一条历史运行记录，供自动权重与曲线叠加使用。
	rec := buildHistoryRecord(sc, tr, eng, snaps)
	if err := r.hist.Save(rec); err != nil {
		return sr, err
	}
	sr.HistoryRun = rec

	if v := sr.Monotonic; v.MainRegressions+v.LowerRegressions+v.UpperRegressions+
		v.PlotsRegressions+v.BytesRegressions+v.StageRegressions+v.AppendDips > 0 {
		sr.Passed = false
		sr.FailureReasons = append(sr.FailureReasons, "检测到进度倒退")
	}
	if sc.WantStallAtSec > 0 {
		if !sr.Stall.Detected {
			sr.Passed = false
			sr.FailureReasons = append(sr.FailureReasons, "注入的停滞未被检出（漏判）")
		}
		if sr.Stall.FalsePositives > 0 {
			sr.Passed = false
			sr.FailureReasons = append(sr.FailureReasons, "存在停滞误判")
		}
		if !sr.Stall.Recovered {
			sr.Passed = false
			sr.FailureReasons = append(sr.FailureReasons, "停滞恢复后未自动解除")
		}
	} else if sr.Stall.FalsePositives > 0 {
		sr.Passed = false
		sr.FailureReasons = append(sr.FailureReasons, "无注入却出现停滞提示（误判）")
	}
	if !resumed && sc.InterruptAtSec > 0 {
		sr.Passed = false
		sr.FailureReasons = append(sr.FailureReasons, "中断续跑流程未完成")
	}
	return sr, nil
}

// checkMonotonic 逐拍核对所有对外进度值严格不倒退。
func checkMonotonic(snaps []model.Snapshot) MonotonicReport {
	var m MonotonicReport
	if len(snaps) < 2 {
		return m
	}
	prev := snaps[0]
	for _, s := range snaps[1:] {
		if s.Overall < prev.Overall-1e-12 {
			m.MainRegressions++
		}
		if s.OverallLower < prev.OverallLower-1e-12 {
			m.LowerRegressions++
		}
		if s.OverallUpper < prev.OverallUpper-1e-12 {
			m.UpperRegressions++
		}
		if s.OverallPlots < prev.OverallPlots-1e-12 {
			m.PlotsRegressions++
		}
		if s.OverallBytes < prev.OverallBytes-1e-12 {
			m.BytesRegressions++
		}
		if s.OverallStages < prev.OverallStages-1e-12 {
			m.StageRegressions++
		}
		prev = s
	}
	return m
}

// checkStall 把检测到的停滞区间与注入窗口对齐：
// 必须在注入窗口内检出、延迟可量化、恢复后解除；窗口外的任何停滞都是误判。
func checkStall(sc scenarios.Scenario, snaps []model.Snapshot) StallReport {
	sr := StallReport{Injected: sc.WantStallAtSec > 0}
	if !sr.Injected {
		// 无注入剧本：任何 stalled=true 都是误判。
		for _, s := range snaps {
			if len(s.StalledStages) > 0 {
				sr.FalsePositives++
			}
		}
		return sr
	}
	var firstStallElapsed float64 = -1
	var everRecovered bool
	wasStalled := false
	for _, s := range snaps {
		elapsed := s.TakenAt.Sub(snaps[0].TakenAt).Seconds()
		st := false
		for _, info := range s.StalledStages {
			if info.Stage == sc.Cfg.Stages[sc.StallStageIdx].Name {
				st = true
			}
		}
		if st {
			// 停滞标记只允许落在注入窗口附近：最早不早于注入点前一个上报节拍
			// （时钟对齐误差），最晚不晚于窗口结束后一个自动时限（检出延迟）。
			if elapsed < sc.WantStallAtSec-0.6 || elapsed > sc.StallEndSec+4 {
				sr.FalsePositives++
			}
			if firstStallElapsed < 0 {
				firstStallElapsed = elapsed
			}
			wasStalled = true
		} else if wasStalled {
			everRecovered = true
		}
	}
	if firstStallElapsed >= 0 {
		sr.Detected = true
		sr.DetectDelaySec = firstStallElapsed - sc.WantStallAtSec
	}
	sr.Recovered = everRecovered
	return sr
}

// checkETAConvergence 按真实完成进度分 5 个桶，统计 ETA 预估剩余时间的
// 平均绝对误差与偏差，展示误差随作业推进如何收敛。
func checkETAConvergence(snaps []model.Snapshot, oracle []engine.OracleSample) []ETAErr {
	if len(oracle) == 0 {
		return nil
	}
	totalDur := oracle[len(oracle)-1].ElapsedSec
	buckets := [5]ETAErr{{ProgressBucket: "0-20%"}, {ProgressBucket: "20-40%"},
		{ProgressBucket: "40-60%"}, {ProgressBucket: "60-80%"}, {ProgressBucket: "80-100%"}}
	var absSum, biasSum [5]float64
	var n [5]int

	oi := 0
	for _, s := range snaps {
		elapsed := s.TakenAt.Sub(snaps[0].TakenAt).Seconds()
		// 找最近的 oracle 真值点。
		for oi+1 < len(oracle) && oracle[oi+1].ElapsedSec <= elapsed {
			oi++
		}
		trueRemain := totalDur - elapsed
		estRemain := float64(s.ETA.RemainingMs) / 1000.0
		// 用真实完成比例选桶。
		frac := oracle[oi].TrueFraction
		b := int(frac * 5)
		if b > 4 {
			b = 4
		}
		absSum[b] += absFloat(estRemain - trueRemain)
		biasSum[b] += estRemain - trueRemain
		n[b]++
	}
	out := make([]ETAErr, 0, 5)
	for i := range buckets {
		if n[i] == 0 {
			continue
		}
		out = append(out, ETAErr{
			ProgressBucket: buckets[i].ProgressBucket,
			MAESec:         absSum[i] / float64(n[i]),
			BiasSec:        biasSum[i] / float64(n[i]),
			Samples:        n[i],
		})
	}
	return out
}

func buildHistoryRecord(sc scenarios.Scenario, tr *tracker.Tracker,
	eng *engine.Engine, snaps []model.Snapshot) *history.RunRecord {
	rec := &history.RunRecord{
		JobID: sc.Cfg.JobID, RunID: tr.RunID(), Host: "selftest",
		FinishedAt: tr.Snapshot().TakenAt, Finished: true,
		Stages: tr.StageRecords(),
	}
	if len(snaps) == 0 {
		return rec
	}
	snaps0 := snaps[0].TakenAt
	rec.StartedAt = snaps0
	for _, s := range snaps {
		rec.Curve = append(rec.Curve, history.CurvePoint{
			ElapsedSec: s.TakenAt.Sub(snaps0).Seconds(),
			Overall:    s.Overall, Lower: s.OverallLower, Upper: s.OverallUpper,
			ETARemain: float64(s.ETA.RemainingMs) / 1000.0,
		})
	}
	return rec
}

func fixedSeed(key string) uint64 {
	// 每个剧本固定但不同的种子。
	var h uint64 = 1469598103934665603
	for _, c := range key {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

func absFloat(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}
