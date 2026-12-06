package selftest

import (
	"testing"
	"time"

	"forestprogress/internal/clock"
	"forestprogress/internal/engine"
	"forestprogress/internal/history"
	"forestprogress/internal/scenarios"
	"forestprogress/internal/tracker"
)

// TestAutoWeights 验证需求 1 的第二种模式：权重可按上一次各阶段实际耗时自动标定。
// 先跑一遍生成历史，再用 WeightsAuto=true 重建 tracker，检查权重比例
// 与历史阶段耗时比例一致，且慢阶段拿到更大权重。
func TestAutoWeights(t *testing.T) {
	var sc scenarios.Scenario
	for _, s := range scenarios.All() {
		if s.Key == "speed-gap" {
			sc = s
		}
	}
	histDir := t.TempDir()
	store, err := history.NewStore(histDir)
	if err != nil {
		t.Fatal(err)
	}

	// 第一遍：手动权重，落历史记录。
	start, _ := time.Parse(time.RFC3339, "2026-12-07T08:00:00Z")
	clk := clock.NewSim(start)
	tr := tracker.New(clk, sc.Cfg, "run-1", nil)
	eng := engine.New(sc.Cfg, tr, clk, fixedSeed(sc.Key), virtualStep, sc.Events, "run-1")
	if err := eng.Run(); err != nil {
		t.Fatal(err)
	}
	rec := &history.RunRecord{
		JobID: sc.Cfg.JobID, RunID: "run-1", Host: "machine-A",
		StartedAt: start, FinishedAt: clk.Now(), Finished: true,
		Stages: tr.StageRecords(),
	}
	if err := store.Save(rec); err != nil {
		t.Fatal(err)
	}

	// 取上次各阶段耗时作为自动权重输入。
	latest, err := store.Latest(sc.Cfg.JobID)
	if err != nil || latest == nil {
		t.Fatalf("latest record missing: %v", err)
	}
	durs := make([]time.Duration, len(latest.Stages))
	for i, sr := range latest.Stages {
		durs[i] = sr.Duration
	}

	// 第二遍：自动权重。
	autoCfg := sc.Cfg
	autoCfg.WeightsAuto = true
	clk2 := clock.NewSim(start)
	tr2 := tracker.New(clk2, autoCfg, "run-2", durs)
	snap := tr2.Snapshot()

	// 权重和应归一化为 1。
	var sum float64
	for _, st := range snap.Stages {
		sum += st.Weight
	}
	if absFloat(sum-1) > 1e-9 {
		t.Fatalf("weights not normalized, sum=%v", sum)
	}

	// 慢阶段（每木检尺重算，index 1）历史耗时最长，应拿到最大权重。
	w := snap.Stages
	if !(w[1].Weight > w[0].Weight && w[1].Weight > w[2].Weight) {
		t.Fatalf("slow stage not heaviest, weights=%v,%v,%v", w[0].Weight, w[1].Weight, w[2].Weight)
	}

	// 权重比例应近似等于历史耗时比例（基准阶段耗时非零才比较）。
	base := float64(durs[0])
	if base <= 0 {
		t.Fatal("base stage duration should be positive after floor fix")
	}
	for i := range durs {
		expected := float64(durs[i]) / base
		got := w[i].Weight / w[0].Weight
		if absFloat(got-expected) > 0.05*expected {
			t.Fatalf("stage %d weight ratio %.3f != duration ratio %.3f", i, got, expected)
		}
	}
}

// TestHistoryOverlay 验证需求 7：同一作业不同机器的多次运行都能列出并叠加。
func TestHistoryOverlay(t *testing.T) {
	histDir := t.TempDir()
	store, _ := history.NewStore(histDir)
	for i, host := range []string{"machine-A", "machine-B", "machine-C"} {
		rec := &history.RunRecord{
			JobID: "j1", RunID: time.Duration(i).String(), Host: host,
			StartedAt: time.Now().Add(time.Duration(i) * time.Hour),
			Finished:  true,
			Curve: []history.CurvePoint{
				{ElapsedSec: 0, Overall: 0},
				{ElapsedSec: 10, Overall: 0.5},
				{ElapsedSec: 20, Overall: 1},
			},
		}
		if err := store.Save(rec); err != nil {
			t.Fatal(err)
		}
	}
	runs, err := store.List("j1")
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 3 {
		t.Fatalf("want 3 overlay runs, got %d", len(runs))
	}
	hosts := map[string]bool{}
	for _, r := range runs {
		hosts[r.Host] = true
		if len(r.Curve) != 3 {
			t.Fatalf("curve points lost for %s", r.Host)
		}
	}
	if len(hosts) != 3 {
		t.Fatalf("hosts not preserved: %v", hosts)
	}
}
