package selftest

import (
	"sync"
	"testing"
	"time"

	"forestprogress/internal/clock"
	"forestprogress/internal/model"
	"forestprogress/internal/scenarios"
	"forestprogress/internal/tracker"
)

// TestQueryDoesNotBlockWorkers 验证需求 6：大量并发查询与 worker 上报同时进行，
// 作业仍能正常推进到完成，且所有快照一致、无数据竞争（配合 -race 运行）。
func TestQueryDoesNotBlockWorkers(t *testing.T) {
	var sc scenarios.Scenario
	for _, s := range scenarios.All() {
		if s.Key == "speed-gap" {
			sc = s
		}
	}
	start, _ := time.Parse(time.RFC3339, "2026-12-07T08:00:00Z")
	clk := clock.NewSim(start)
	tr := tracker.New(clk, sc.Cfg, "race", nil)
	tr.StartStage(0)

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// 100 个高频查询协程，模拟很多人同时看同一个作业。
	for q := 0; q < 100; q++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					snap := tr.Snapshot()
					// 快照必须自洽：进度在 [0,1]，阶段数与配置一致。
					if snap.Overall < 0 || snap.Overall > 1 ||
						len(snap.Stages) < len(sc.Cfg.Stages) {
						t.Errorf("inconsistent snapshot: overall=%v stages=%d",
							snap.Overall, len(snap.Stages))
						return
					}
				}
			}
		}()
	}

	// 主协程模拟 worker 上报 + 节拍采样，跑到全部阶段完成。
	for i := 0; i < len(sc.Cfg.Stages); i++ {
		if i > 0 {
			tr.CompleteStage(i - 1)
			tr.StartStage(i)
		}
		cfg := sc.Cfg.Stages[i]
		total := cfg.TotalPlots
		var done int64
		for done < total {
			step := cfg.BaseSpeed * float64(cfg.Parallelism) * 0.2
			batch := int64(step)
			if batch < 1 {
				batch = 1
			}
			if done+batch > total {
				batch = total - done
			}
			tr.AddWork(i, batch, batch*cfg.BytesPerPlot)
			done += batch
			clk.Advance(200 * time.Millisecond)
			tr.Tick(clk.Now())
		}
	}
	tr.CompleteStage(len(sc.Cfg.Stages) - 1)
	tr.Finish()

	close(stop)
	wg.Wait()

	final := tr.Snapshot()
	if final.State != "done" {
		t.Fatalf("job not done under concurrent query load: state=%s", final.State)
	}
	// 三个口径最终都应到达 1。
	if final.OverallPlots < 0.999 || final.OverallStages < 0.999 {
		t.Fatalf("final progress incomplete: plots=%v stages=%v",
			final.OverallPlots, final.OverallStages)
	}
}

// TestMonotonicUnderAppend 专门压测需求 3：反复追加新活，显示进度绝不下跌。
func TestMonotonicUnderAppend(t *testing.T) {
	cfg := model.JobConfig{
		JobID: "append-race", ReportInterval: 200 * time.Millisecond,
		Stages: []model.StageConfig{{
			Name: "s", TotalPlots: 1000, TotalBytes: 1000 * 100,
			Parallelism: 1, BaseSpeed: 50, BytesPerPlot: 100,
		}},
	}
	start, _ := time.Parse(time.RFC3339, "2026-12-07T08:00:00Z")
	clk := clock.NewSim(start)
	tr := tracker.New(clk, cfg, "a", nil)
	tr.StartStage(0)

	prev := tr.Snapshot().Overall
	var done int64
	total := int64(1000)
	for cycle := 0; cycle < 20; cycle++ {
		// 每轮先干一部分活，再追加，再采样，检查全程不下跌。
		for k := 0; k < 5; k++ {
			tr.AddWork(0, 40, 40*100)
			done += 40
			clk.Advance(200 * time.Millisecond)
			tr.Tick(clk.Now())
			cur := tr.Snapshot().Overall
			if cur < prev-1e-12 {
				t.Fatalf("progress regressed after work: %.6f -> %.6f", prev, cur)
			}
			prev = cur
		}
		if err := tr.AppendWork(0, 200, 200*100); err != nil {
			t.Fatal(err)
		}
		total += 200
		clk.Advance(200 * time.Millisecond)
		tr.Tick(clk.Now())
		cur := tr.Snapshot().Overall
		if cur < prev-1e-12 {
			t.Fatalf("progress regressed at append #%d: %.6f -> %.6f", cycle, prev, cur)
		}
		prev = cur
	}
	if tr.Snapshot().TotalPlots != total {
		t.Fatalf("total not tracked: got %d want %d", tr.Snapshot().TotalPlots, total)
	}
}
