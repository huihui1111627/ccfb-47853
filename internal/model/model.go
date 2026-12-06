// Package model 定义作业配置、运行快照等跨包共享的数据结构。
// 所有对外快照都是不可变值对象：HTTP 查询直接序列化快照，
// 不会碰到正在变化的内部状态，做到“查询不打扰作业”。
package model

import "time"

// Metric 是进度的三种统计口径。
type Metric string

const (
	MetricPlots  Metric = "plots"  // 已处理样地块数
	MetricBytes  Metric = "bytes"  // 已读字节
	MetricStages Metric = "stages" // 已完成阶段数
)

// StageConfig 描述一个阶段的静态配置。
type StageConfig struct {
	Name string `json:"name"`
	// 权重：手动配置模式下直接使用；为 0 时由配置加载逻辑补默认值。
	Weight float64 `json:"weight"`
	// TotalPlots / TotalBytes 为该阶段预估工作量。
	// UnknownTotal=true 时预估值仅用于 ETA 参考，整体进度不计入这部分分母，
	// 实际总量在运行中通过 CorrectTotal 修正。
	TotalPlots   int64 `json:"totalPlots"`
	TotalBytes   int64 `json:"totalBytes"`
	UnknownTotal bool  `json:"unknownTotal"`
	// Parallelism 模拟并行度（并行 worker 数）。
	Parallelism int `json:"parallelism"`
	// BaseSpeed 每个 worker 每 tick 的基础处理速度（块/tick）。
	BaseSpeed float64 `json:"baseSpeed"`
	// BytesPerPlot 每块平均字节数，用于把块数换算成字节口径。
	BytesPerPlot int64 `json:"bytesPerPlot"`
	// StallTimeout 停滞判定时限。<=0 时由追踪器按阶段速度自动推导。
	StallTimeout time.Duration `json:"stallTimeout"`
	// StallTimeoutK 自动推导时限时使用的倍数：timeout = K / 吞吐折算的块耗时，
	// 再夹在 [min,max] 内。默认 20。
	StallTimeoutK float64 `json:"stallTimeoutK"`
}

// JobConfig 是一次作业的完整配置。
type JobConfig struct {
	JobID       string `json:"jobId"`
	JobName     string `json:"jobName"`
	WeightsAuto bool   `json:"weightsAuto"` // true=按上一次实际耗时定权重
	// HistoryDir 存放历次运行记录，自动权重与曲线叠加都从这里读。
	HistoryDir     string        `json:"historyDir"`
	ReportInterval time.Duration `json:"reportInterval"` // 上报节拍（追踪器采样周期）
	QueryInterval  time.Duration `json:"queryInterval"`  // 网页建议查询周期，仅文档/前端用
	Stages         []StageConfig `json:"stages"`
}

// StageSnapshot 是单个阶段在某一时刻的不可变快照。
type StageSnapshot struct {
	Index        int     `json:"index"`
	Name         string  `json:"name"`
	State        string  `json:"state"` // pending|running|done
	Weight       float64 `json:"weight"`
	UnknownTotal bool    `json:"unknownTotal"`

	DonePlots  int64 `json:"donePlots"`
	TotalPlots int64 `json:"totalPlots"` // 未知总量阶段为当前预估值
	DoneBytes  int64 `json:"doneBytes"`
	TotalBytes int64 `json:"totalBytes"`

	// FractionPlots/Bytes：该阶段两种口径的完成比例 [0,1]。
	// 未知总量阶段分母用预估值，标记 Estimated=true，只作参考。
	FractionPlots float64 `json:"fractionPlots"`
	FractionBytes float64 `json:"fractionBytes"`
	Estimated     bool    `json:"estimated"`

	// 该阶段对“已完成阶段数”口径贡献的比例：未完成 0，完成 1。
	FractionStage float64 `json:"fractionStage"`

	SpeedPlotsPerSec float64 `json:"speedPlotsPerSec"`
	SpeedBytesPerSec float64 `json:"speedBytesPerSec"`
	StallTimeoutMs   int64   `json:"stallTimeoutMs"`
	Stalled          bool    `json:"stalled"`
}

// Point 是一条时序采样点。
type Point struct {
	T     time.Time `json:"t"`
	Value float64   `json:"value"`
}

// ETAInfo 是预估剩余时间信息。
type ETAInfo struct {
	// RemainingMs 是当前采用的预估剩余时长（毫秒）；未知总量阶段参与时为推测值。
	RemainingMs int64 `json:"remainingMs"`
	// ETA 是预估完成时刻。
	ETA time.Time `json:"eta"`
	// Method: rate(按实测吞吐外推) | history(按历次耗时) | speculative(含未知总量推测)
	Method string `json:"method"`
	// Confidence 0~1，运行越久、已知信息越多越高。
	Confidence float64 `json:"confidence"`
}

// DivergenceNote 解释三种口径为什么会拉开差距。
type DivergenceNote struct {
	MaxGap         float64  `json:"maxGap"` // 三个整体比例的最大差值
	PlotsFraction  float64  `json:"plotsFraction"`
	BytesFraction  float64  `json:"bytesFraction"`
	StagesFraction float64  `json:"stagesFraction"`
	Reasons        []string `json:"reasons"`
}

// Snapshot 是一次查询拿到的完整作业快照（值拷贝，查询方只读）。
type Snapshot struct {
	JobID     string    `json:"jobId"`
	JobName   string    `json:"jobName"`
	TakenAt   time.Time `json:"takenAt"`
	StartedAt time.Time `json:"startedAt"`
	State     string    `json:"state"` // running|done|stalled(整体停滞提示仍逐阶段给出)

	Stages []StageSnapshot `json:"stages"`

	// 三个口径的整体进度比例 [0,1]，均保证单调不倒退。
	OverallPlots  float64 `json:"overallPlots"`
	OverallBytes  float64 `json:"overallBytes"`
	OverallStages float64 `json:"overallStages"`
	// Overall 是网页主进度条使用的综合值：按权重的阶段比例（块口径），
	// 未知总量阶段按“已确认下界/推测上界”分别给出。
	Overall         float64 `json:"overall"`
	OverallLower    float64 `json:"overallLower"` // 只统计已知工作量的确认下界
	OverallUpper    float64 `json:"overallUpper"` // 含未知阶段按预估的推测上界
	UnknownIncluded bool    `json:"unknownIncluded"`

	// 原始计数（也用于解释口径差异）。
	TotalDonePlots int64   `json:"totalDonePlots"`
	TotalPlots     int64   `json:"totalPlots"`
	TotalDoneBytes int64   `json:"totalDoneBytes"`
	TotalBytes     int64   `json:"totalBytes"`
	StagesDone     int     `json:"stagesDone"`
	StagesTotal    int     `json:"stagesTotal"`
	KnownWeight    float64 `json:"knownWeight"` // 已知总量阶段的权重和
	TotalWeight    float64 `json:"totalWeight"`

	ETA ETAInfo `json:"eta"`

	Divergence DivergenceNote `json:"divergence"`

	// StalledStages 列出当前被判停滞的阶段名与已停滞时长。
	StalledStages []StallInfo `json:"stalledStages"`
	// Events 是最近的停滞/恢复等事件（环形缓冲）。
	Events []Event `json:"events"`
}

// EnsureNonNil 让对外 JSON 把空集合输出成 [] 而不是 null，前端无需判空。
func (s *Snapshot) EnsureNonNil() {
	if s.StalledStages == nil {
		s.StalledStages = []StallInfo{}
	}
	if s.Events == nil {
		s.Events = []Event{}
	}
	if s.Stages == nil {
		s.Stages = []StageSnapshot{}
	}
	if s.Divergence.Reasons == nil {
		s.Divergence.Reasons = []string{}
	}
}

// StallInfo 描述一个阶段的停滞状态。
type StallInfo struct {
	Stage     string    `json:"stage"`
	Since     time.Time `json:"since"`
	ElapsedMs int64     `json:"elapsedMs"` // 已停滞时长，毫秒
	TimeoutMs int64     `json:"timeoutMs"` // 该阶段停滞时限，毫秒
}

// Event 是停滞/恢复/追加/修正等运行事件。
type Event struct {
	At      time.Time `json:"at"`
	Kind    string    `json:"kind"` // stall|recover|append|correct|stage_add|resume
	Stage   string    `json:"stage"`
	Message string    `json:"message"`
}
