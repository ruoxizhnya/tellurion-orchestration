package plan_test

// 跨仓切窗对拍（2026-12-01）。
//
// 背景：orchestration 与 core 各有一份切窗实现，锁由 core 签发、折由编排切。
// 两份口径一旦分叉，父作业要么提交被 `window_lock_mismatch` 拒（2026-12-01
// 实测：purge>0 时必然分叉），要么更糟——锁盖的折与实际跑的折不是同一组。
//
// 做法：两仓各持一份**逐字节相同**的 `testdata/window_parity.json`，各自对本仓
// 实现断言同一组折边界。任一侧改口径而没同步改基准，本仓用例立刻红。
// 局限：基准是静态向量，跨仓的「同一份」靠同步修改纪律保证——所以两仓副本必须
// 同批改（见基准文件里的 note）；把算法收敛成单一实现已登记为设计项。

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"tellurion-orchestration/internal/plan"
)

type parityFixture struct {
	Note     string              `json:"note"`
	Calendar []string            `json:"calendar"`
	Cases    []parityFixtureCase `json:"cases"`
}

type parityFixtureCase struct {
	Name        string       `json:"name"`
	TrainDays   int          `json:"train_days"`
	TestDays    int          `json:"test_days"`
	StepDays    int          `json:"step_days"`
	PurgeDays   int          `json:"purge_days"`
	EmbargoDays int          `json:"embargo_days"`
	Folds       []parityFold `json:"folds"`
}

type parityFold struct {
	Fold       int    `json:"fold"`
	TrainStart string `json:"train_start"`
	TrainEnd   string `json:"train_end"`
	TestStart  string `json:"test_start"`
	TestEnd    string `json:"test_end"`
}

func TestWindowParityWithCore(t *testing.T) {
	raw, err := os.ReadFile("testdata/window_parity.json")
	if err != nil {
		t.Fatalf("读对拍基准: %v", err)
	}
	var fx parityFixture
	if err := json.Unmarshal(raw, &fx); err != nil {
		t.Fatalf("解析对拍基准: %v", err)
	}
	if len(fx.Calendar) == 0 || len(fx.Cases) == 0 {
		t.Fatal("对拍基准不能为空（空基准会让用例永远通过）")
	}
	days := make([]time.Time, len(fx.Calendar))
	for i, raw := range fx.Calendar {
		d, err := time.Parse(plan.DateLayout, raw)
		if err != nil {
			t.Fatalf("日历第 %d 项 %q: %v", i, raw, err)
		}
		days[i] = d
	}

	for _, c := range fx.Cases {
		t.Run(c.Name, func(t *testing.T) {
			if c.PurgeDays == 0 && c.EmbargoDays == 0 {
				t.Fatalf("对拍基准的隔离带合计为 0，不构成有效用例")
			}
			cfg := plan.WindowConfig{
				TrainDays:   c.TrainDays,
				TestDays:    c.TestDays,
				StepDays:    c.StepDays,
				PurgeDays:   c.PurgeDays,
				EmbargoDays: c.EmbargoDays,
			}
			windows, err := plan.SplitWindows(days, cfg)
			if err != nil {
				t.Fatalf("SplitWindows: %v", err)
			}
			if len(windows) != len(c.Folds) {
				t.Fatalf("折数 = %d, want %d（与 core 基准不一致）", len(windows), len(c.Folds))
			}
			for i, want := range c.Folds {
				win := windows[i]
				got := parityFold{
					Fold:       win.Index,
					TrainStart: win.TrainStart.Format(plan.DateLayout),
					TrainEnd:   win.TrainEnd.Format(plan.DateLayout),
					TestStart:  win.TestStart.Format(plan.DateLayout),
					TestEnd:    win.TestEnd.Format(plan.DateLayout),
				}
				if got != want {
					t.Fatalf("第 %d 折与 core 基准不一致:\n got %+v\nwant %+v", i+1, got, want)
				}
			}
		})
	}
}
