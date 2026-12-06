// Package server 提供进度查询的 HTTP 接口与静态网页托管。
//
// 查询与上报解耦（需求 6）：worker 上报走原子加法、追踪器按上报节拍采样；
// 所有 HTTP 接口只调用 Snapshot()/Series() 读不可变快照，拿读锁拷贝后立即释放，
// 不触发任何 ETA 或停滞计算。因此哪怕成百上千人同时刷新页面，也不会拖慢作业。
package server

import (
	"encoding/json"
	"net/http"
	"time"

	"forestprogress/internal/history"
	"forestprogress/internal/model"
	"forestprogress/internal/tracker"
)

// Server 持有当前作业追踪器与历史存储。
type Server struct {
	tr   *tracker.Tracker
	hist *history.Store
	mux  *http.ServeMux
}

func New(tr *tracker.Tracker, hist *history.Store, staticDir string) *Server {
	s := &Server{tr: tr, hist: hist, mux: http.NewServeMux()}
	s.routes(staticDir)
	return s
}

func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) routes(staticDir string) {
	s.mux.HandleFunc("GET /api/snapshot", s.handleSnapshot)
	s.mux.HandleFunc("GET /api/series", s.handleSeries)
	s.mux.HandleFunc("GET /api/history", s.handleHistory)
	s.mux.HandleFunc("GET /api/config", s.handleConfig)
	if staticDir != "" {
		s.mux.Handle("GET /", http.FileServer(http.Dir(staticDir)))
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

// handleSnapshot 返回当前作业的完整不可变快照（网页轮询的主接口）。
func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	snap := s.tr.Snapshot()
	snap.EnsureNonNil()
	writeJSON(w, snap)
}

// SeriesResp 携带进度曲线与 ETA 曲线。
type SeriesResp struct {
	Progress []model.Point `json:"progress"`
	ETA      []model.Point `json:"eta"`
	Start    time.Time     `json:"start"`
}

func (s *Server) handleSeries(w http.ResponseWriter, r *http.Request) {
	prog, eta := s.tr.Series(), s.tr.ETASeries()
	if prog == nil {
		prog = []model.Point{}
	}
	if eta == nil {
		eta = []model.Point{}
	}
	writeJSON(w, SeriesResp{
		Progress: prog,
		ETA:      eta,
		Start:    s.tr.Snapshot().StartedAt,
	})
}

// HistoryResp 是历次运行叠加数据，横轴统一用开工后经过秒数。
type HistoryResp struct {
	JobID string               `json:"jobId"`
	Runs  []*history.RunRecord `json:"runs"`
}

func (s *Server) handleHistory(w http.ResponseWriter, r *http.Request) {
	jobID := r.URL.Query().Get("jobId")
	if jobID == "" {
		jobID = s.tr.Config().JobID
	}
	runs, err := s.hist.List(jobID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if runs == nil {
		runs = []*history.RunRecord{}
	}
	writeJSON(w, HistoryResp{JobID: jobID, Runs: runs})
}

func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	cfg := s.tr.Config()
	writeJSON(w, struct {
		Config         model.JobConfig `json:"config"`
		ReportInterval time.Duration   `json:"reportInterval"`
		QueryInterval  time.Duration   `json:"queryInterval"`
	}{Config: cfg, ReportInterval: cfg.ReportInterval, QueryInterval: cfg.QueryInterval})
}

// ListenAndServe 启动 HTTP 服务。
func (s *Server) ListenAndServe(addr string) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           s.mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return srv.ListenAndServe()
}
