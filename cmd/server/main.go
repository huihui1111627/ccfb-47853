// server 命令：启动一个模拟长作业并托管进度网页。
// 引擎用虚拟时钟确定性快速推进（可配速度倍率），HTTP 查询与作业上报完全解耦。
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"

	"forestprogress/internal/clock"
	"forestprogress/internal/engine"
	"forestprogress/internal/history"
	"forestprogress/internal/scenarios"
	"forestprogress/internal/server"
	"forestprogress/internal/tracker"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP 监听地址")
	scenarioKey := flag.String("scenario", "speed-gap", "剧本 key: speed-gap|wrong-estimate|stall|interrupt|unknown-total|append")
	histDir := flag.String("history", "testdata/history", "历史运行记录目录")
	staticDir := flag.String("static", "web", "静态网页目录")
	seed := flag.Uint64("seed", 20261207, "固定随机种子")
	wallTick := flag.Duration("walltick", 30*time.Millisecond, "每个虚拟节拍对应的真实墙钟时间（演示速度，越小跑得越快）")
	flag.Parse()

	var sc scenarios.Scenario
	for _, s := range scenarios.All() {
		if s.Key == *scenarioKey {
			sc = s
		}
	}
	if sc.Key == "" {
		log.Fatalf("unknown scenario %q", *scenarioKey)
	}

	hist, err := history.NewStore(*histDir)
	if err != nil {
		log.Fatal(err)
	}

	// 自动权重：若历史里有同作业记录，取上次各阶段耗时。
	var autoWeights []time.Duration
	cfg := sc.Cfg
	if cfg.WeightsAuto {
		if latest, _ := hist.Latest(cfg.JobID); latest != nil {
			for _, sr := range latest.Stages {
				autoWeights = append(autoWeights, sr.Duration)
			}
		}
	}

	start := time.Date(2026, 12, 7, 8, 0, 0, 0, time.UTC)
	clk := clock.NewSim(start)
	runID := fmt.Sprintf("%s-%d", sc.Key, start.Unix())
	tr := tracker.New(clk, cfg, runID, autoWeights, tracker.WithHost("demo"))

	srv := server.New(tr, hist, *staticDir)
	step := 200 * time.Millisecond
	eng := engine.New(cfg, tr, clk, *seed, step, sc.Events, runID).
		WithWallDelay(*wallTick)

	// 作业在后台 goroutine 跑（虚拟时钟，很快跑完并保留最终快照）。
	go func() {
		if err := eng.Run(); err != nil {
			log.Printf("engine error: %v", err)
			return
		}
		rec := &history.RunRecord{
			JobID: cfg.JobID, RunID: runID, Host: "demo",
			StartedAt: start, FinishedAt: clk.Now(), Finished: true,
			Stages: tr.StageRecords(),
		}
		for _, p := range tr.Series() {
			rec.Curve = append(rec.Curve, history.CurvePoint{
				ElapsedSec: p.T.Sub(start).Seconds(), Overall: p.Value,
			})
		}
		if err := hist.Save(rec); err != nil {
			log.Printf("history save: %v", err)
		}
		log.Printf("作业完成，运行记录 %s 已归档", runID)
	}()

	log.Printf("进度网页: http://localhost%s/ （剧本：%s）", *addr, sc.Title)
	if err := srv.ListenAndServe(*addr); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
