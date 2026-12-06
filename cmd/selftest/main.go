// selftest 命令：跑全部固定种子剧本，用 oracle 真值核对单调性、停滞判定、
// ETA 收敛，把实测数字写到 testdata/selftest-report.json 并在控制台汇总。
package main

import (
	"flag"
	"fmt"
	"os"

	"forestprogress/internal/selftest"
)

func main() {
	histDir := flag.String("history", "testdata/history", "历次运行记录目录")
	out := flag.String("out", "testdata/selftest-report.json", "自测报告输出路径")
	flag.Parse()

	rep, err := selftest.Run(*histDir, *out)
	if err != nil {
		fmt.Fprintf(os.Stderr, "selftest failed: %v\n", err)
		os.Exit(1)
	}
	printConsole(rep)
	if !rep.AllPassed {
		os.Exit(2)
	}
}

func printConsole(rep *selftest.Report) {
	fmt.Println("================ 长作业进度模块自测报告 ================")
	for _, s := range rep.Scenarios {
		status := "PASS"
		if !s.Passed {
			status = "FAIL"
		}
		fmt.Printf("\n[%s] %s（%s）虚拟时长 %.1fs，采样 %d 点\n",
			status, s.Title, s.Key, s.VirtualDurSec, s.OracleSamples)
		m := s.Monotonic
		fmt.Printf("  单调核对: 综合/下界/上界/块/字节/阶段 倒退次数 = %d/%d/%d/%d/%d/%d，追加跳水 %d\n",
			m.MainRegressions, m.LowerRegressions, m.UpperRegressions,
			m.PlotsRegressions, m.BytesRegressions, m.StageRegressions, m.AppendDips)
		if s.Stall.Injected {
			st := s.Stall
			fmt.Printf("  停滞核对: 检出=%v 检出延迟=%.2fs 误判=%d 恢复解除=%v\n",
				st.Detected, st.DetectDelaySec, st.FalsePositives, st.Recovered)
		} else {
			fmt.Printf("  停滞核对: 无注入，误判次数=%d\n", s.Stall.FalsePositives)
		}
		if len(s.ETAErrors) > 0 {
			fmt.Printf("  ETA 预估误差随进度收敛（MAE/偏差，单位虚拟秒）:\n")
			for _, e := range s.ETAErrors {
				fmt.Printf("    进度 %-8s MAE %7.2f  偏差 %+7.2f  样本 %d\n",
					e.ProgressBucket, e.MAESec, e.BiasSec, e.Samples)
			}
		}
		for _, f := range s.FailureReasons {
			fmt.Printf("  !! %s\n", f)
		}
	}
	fmt.Println("\n=======================================================")
	if rep.AllPassed {
		fmt.Println("全部剧本通过：进度无倒退，停滞判定零误判零漏判。")
	} else {
		fmt.Println("存在未通过项，见上。")
	}
}
