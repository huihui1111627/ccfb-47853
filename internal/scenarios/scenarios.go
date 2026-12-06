// Package scenarios 用固定种子生成自测作业剧本，覆盖题目要求的全部异常形态：
// 阶段速度相差很大、工作量估错后修正、中途停滞、中断续跑、未知总量、中途追加。
// 每个剧本返回的配置与事件序列都是确定的，任何机器上重跑结果一致。
package scenarios

import (
	"time"

	"forestprogress/internal/engine"
	"forestprogress/internal/model"
)

// Scenario 是一个完整自测剧本。
type Scenario struct {
	Key    string
	Title  string
	Desc   string
	Cfg    model.JobConfig
	Events []engine.Event
	// WantStallAtSec / StallEndSec：注入停滞的时间窗，自测用来核对停滞判定
	// “既不误判也不漏判”。零值表示该剧本无注入停滞。
	WantStallAtSec float64
	StallEndSec    float64
	StallStageIdx  int
	// InterruptAtSec>0 表示该剧本需要在此时刻中断并续跑。
	InterruptAtSec float64
	// AutoWeights：true 时先用同一剧本跑一遍生成历史，再开自动权重新跑。
	AutoWeights bool
}

func baseCfg(id, name string, weightsAuto bool, stages []model.StageConfig) model.JobConfig {
	return model.JobConfig{
		JobID:          id,
		JobName:        name,
		WeightsAuto:    weightsAuto,
		HistoryDir:     "testdata/history",
		ReportInterval: 200 * time.Millisecond, // 虚拟时钟节拍，自测中代表 1 个虚拟秒
		QueryInterval:  500 * time.Millisecond,
		Stages:         stages,
	}
}

// All 返回全部固定种子剧本。
func All() []Scenario {
	return []Scenario{
		speedGap(),
		wrongEstimate(),
		stall(),
		interruptResume(),
		unknownTotal(),
		appendWork(),
	}
}

// 1) 阶段速度相差很大：一个飞快的小文件阶段，一个极慢的大样地阶段。
func speedGap() Scenario {
	stages := []model.StageConfig{
		{Name: "档案读取", Weight: 1, TotalPlots: 400, TotalBytes: 400 * 4096,
			Parallelism: 8, BaseSpeed: 200, BytesPerPlot: 4096},
		{Name: "每木检尺重算", Weight: 4, TotalPlots: 6000, TotalBytes: 6000 * 1_000_000,
			Parallelism: 2, BaseSpeed: 8, BytesPerPlot: 1_000_000,
			StallTimeout: 15 * time.Second}, // 慢阶段显式给宽松时限，演示按阶段不同而不同
		{Name: "结果回写", Weight: 1, TotalPlots: 6000, TotalBytes: 6000 * 8192,
			Parallelism: 4, BaseSpeed: 120, BytesPerPlot: 8192},
	}
	return Scenario{
		Key: "speed-gap", Title: "阶段速度相差 25 倍",
		Desc: "快阶段几秒跑完，慢阶段每拍仅个位数产出，验证慢阶段不会被误判停滞。",
		Cfg:  baseCfg("job-speed-gap", "森林复查-速度悬殊剧本", false, stages),
	}
}

// 2) 工作量估错后修正：第一阶段预估 2000 块，剧本在 30% 处修正为真实 3200 块。
func wrongEstimate() Scenario {
	stages := []model.StageConfig{
		{Name: "底图加载", Weight: 1, TotalPlots: 2000, TotalBytes: 2000 * 65536,
			Parallelism: 4, BaseSpeed: 60, BytesPerPlot: 65536},
		{Name: "检尺计算", Weight: 3, TotalPlots: 5000, TotalBytes: 5000 * 500_000,
			Parallelism: 4, BaseSpeed: 40, BytesPerPlot: 500_000},
	}
	events := []engine.Event{
		{AtSec: 12, Kind: engine.EvCorrect, StageIdx: 0, Plots: 3200},
	}
	return Scenario{
		Key: "wrong-estimate", Title: "工作量低估 60% 后修正",
		Desc:   "预估 2000 块、实际 3200 块，中途 CorrectTotal 修正，验证修正后进度仍单调。",
		Cfg:    baseCfg("job-wrong-est", "森林复查-估错修正剧本", false, stages),
		Events: events,
	}
}

// 3) 中途停滞：第 20 秒注入 8 秒坏文件卡死，验证停滞被检出且恢复后自动解除。
func stall() Scenario {
	// 工作量足够大，保证第 20~35 秒停滞窗口完整落在第一阶段运行期内。
	// 稳态 4×30=120 块/秒，8000 块约 67 秒，第 20 秒时仅完成约 1/3。
	stages := []model.StageConfig{
		{Name: "样地扫描", Weight: 2, TotalPlots: 16000, TotalBytes: 16000 * 100_000,
			Parallelism: 4, BaseSpeed: 30, BytesPerPlot: 100_000,
			StallTimeout: 4 * time.Second}, // 显式时限，演示按阶段配置不同阈值
		{Name: "数据校验", Weight: 2, TotalPlots: 16000, TotalBytes: 16000 * 100_000,
			Parallelism: 4, BaseSpeed: 30, BytesPerPlot: 100_000},
	}
	events := []engine.Event{
		// 停滞窗口 15 秒，明显大于该阶段自动时限（约 3.3 秒），保证一定检出；
		// 同时窗口完全落在仍在运行的阶段内。
		{AtSec: 20, Kind: engine.EvStall, StageIdx: 0, StallSec: 15},
	}
	return Scenario{
		Key: "stall", Title: "坏文件导致中途停滞 15 秒",
		Desc:           "第 20 秒起连续 15 秒零产出，验证按阶段时限检出停滞、恢复后解除，且无其它误判。",
		Cfg:            baseCfg("job-stall", "森林复查-停滞剧本", false, stages),
		Events:         events,
		WantStallAtSec: 20, StallEndSec: 35, StallStageIdx: 0,
	}
}

// 4) 中断续跑：第 15 秒写 checkpoint 退出，新进程从断点继续，总进度不回退。
func interruptResume() Scenario {
	// 工作量足够大，保证第 15 秒时作业仍在第一阶段，中断点真实可达。
	stages := []model.StageConfig{
		{Name: "分片处理A", Weight: 1, TotalPlots: 6000, TotalBytes: 6000 * 100_000,
			Parallelism: 4, BaseSpeed: 40, BytesPerPlot: 100_000},
		{Name: "分片处理B", Weight: 1, TotalPlots: 6000, TotalBytes: 6000 * 100_000,
			Parallelism: 4, BaseSpeed: 40, BytesPerPlot: 100_000},
		{Name: "汇总", Weight: 1, TotalPlots: 2000, TotalBytes: 2000 * 10_000,
			Parallelism: 2, BaseSpeed: 60, BytesPerPlot: 10_000},
	}
	return Scenario{
		Key: "interrupt", Title: "运行 15 秒后中断并续跑",
		Desc:           "中断点落 checkpoint，恢复后计数对齐断点、进度不回退，最终正常跑完。",
		Cfg:            baseCfg("job-interrupt", "森林复查-中断续跑剧本", false, stages),
		InterruptAtSec: 15,
	}
}

// 5) 未知总量阶段：第二阶段事先不知道总量，跑完才知道，验证确认下界/推测上界规则。
func unknownTotal() Scenario {
	stages := []model.StageConfig{
		{Name: "已知-清单核对", Weight: 1, TotalPlots: 2000, TotalBytes: 2000 * 50_000,
			Parallelism: 4, BaseSpeed: 50, BytesPerPlot: 50_000},
		{Name: "未知-历史档案补录", Weight: 3, TotalPlots: 3000, TotalBytes: 3000 * 50_000,
			UnknownTotal: true, Parallelism: 4, BaseSpeed: 45, BytesPerPlot: 50_000},
		{Name: "已知-终检", Weight: 1, TotalPlots: 1500, TotalBytes: 1500 * 50_000,
			Parallelism: 4, BaseSpeed: 50, BytesPerPlot: 50_000},
	}
	return Scenario{
		Key: "unknown-total", Title: "含未知总量阶段",
		Desc: "中间阶段真实总量对进度系统不可见，整体进度给确认下界与推测上界，探明后转为已知。",
		Cfg:  baseCfg("job-unknown", "森林复查-未知总量剧本", false, stages),
	}
}

// 6) 中途追加补录样地：第 18 秒追加 1200 块，验证追加瞬间已报进度不下跌。
func appendWork() Scenario {
	stages := []model.StageConfig{
		{Name: "常规样地", Weight: 2, TotalPlots: 4000, TotalBytes: 4000 * 80_000,
			Parallelism: 4, BaseSpeed: 55, BytesPerPlot: 80_000},
		{Name: "复核", Weight: 1, TotalPlots: 2000, TotalBytes: 2000 * 20_000,
			Parallelism: 2, BaseSpeed: 60, BytesPerPlot: 20_000},
	}
	events := []engine.Event{
		{AtSec: 18, Kind: engine.EvAppend, StageIdx: 0, Plots: 1200},
	}
	return Scenario{
		Key: "append", Title: "中途追加 1200 块补录样地",
		Desc:   "追加后总量上调，信用量规则保证追加瞬间及之后显示进度绝不倒退。",
		Cfg:    baseCfg("job-append", "森林复查-追加剧本", false, stages),
		Events: events,
	}
}
