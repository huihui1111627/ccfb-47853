// Package history 持久化历次作业运行记录：自动权重从这里取上一次各阶段耗时，
// 网页上的历次曲线叠加也从这里读。每次运行一个 JSON 文件，纯标准库实现。
package history

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// CurvePoint 是历次运行曲线上的一个点：用“开工后经过的秒数”做横轴，
// 这样不同日期、不同机器上的几次运行可以直接叠在一张图上比较。
type CurvePoint struct {
	ElapsedSec float64 `json:"elapsedSec"`
	Overall    float64 `json:"overall"`
	Lower      float64 `json:"lower"`
	Upper      float64 `json:"upper"`
	ETARemain  float64 `json:"etaRemainSec"`
}

// StageRecord 记录单个阶段的实际耗时与工作量，供自动定权重复用。
type StageRecord struct {
	Name       string        `json:"name"`
	Duration   time.Duration `json:"duration"`
	TotalPlots int64         `json:"totalPlots"`
	DonePlots  int64         `json:"donePlots"`
	TotalBytes int64         `json:"totalBytes"`
	DoneBytes  int64         `json:"doneBytes"`
	UnknownWas bool          `json:"unknownWas"`
}

// RunRecord 是一次完整（或中断）运行的归档记录。
type RunRecord struct {
	JobID       string        `json:"jobId"`
	RunID       string        `json:"runId"`
	Host        string        `json:"host"`
	StartedAt   time.Time     `json:"startedAt"`
	FinishedAt  time.Time     `json:"finishedAt"`
	Finished    bool          `json:"finished"`
	Interrupted bool          `json:"interrupted"`
	Stages      []StageRecord `json:"stages"`
	Curve       []CurvePoint  `json:"curve"`
}

// Store 是目录下 JSON 文件的读写封装，并发安全。
type Store struct {
	dir string
	mu  sync.Mutex
}

func NewStore(dir string) (*Store, error) {
	if dir == "" {
		return nil, errors.New("history dir is empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Store{dir: dir}, nil
}

// Dir 返回存储目录。
func (s *Store) Dir() string { return s.dir }

func (s *Store) path(runID string) string {
	return filepath.Join(s.dir, fmt.Sprintf("run-%s.json", runID))
}

// Save 写入（或覆盖）一条运行记录。
func (s *Store) Save(r *RunRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.path(r.RunID) + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.path(r.RunID))
}

// List 返回某作业的全部运行记录，按开始时间升序。
func (s *Store) List(jobID string) ([]*RunRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	var out []*RunRecord
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		b, err := os.ReadFile(filepath.Join(s.dir, e.Name()))
		if err != nil {
			continue
		}
		var r RunRecord
		if json.Unmarshal(b, &r) != nil || r.JobID != jobID {
			continue
		}
		out = append(out, &r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].StartedAt.Before(out[j].StartedAt) })
	return out, nil
}

// Latest 返回最近一次运行记录（无论是否跑完），没有记录时返回 nil,nil。
func (s *Store) Latest(jobID string) (*RunRecord, error) {
	rs, err := s.List(jobID)
	if err != nil {
		return nil, err
	}
	if len(rs) == 0 {
		return nil, nil
	}
	return rs[len(rs)-1], nil
}
