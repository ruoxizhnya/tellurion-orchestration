package plan

import (
	"encoding/json"
	"math"
	"time"
)

// WindowConfig 是前向验证的窗口参数（wire 用 snake_case，见
// docs/ARCHITECTURE.md §9.3 的 `WalkForwardParams`）。
//
// 三个长度都是**交易日数**，不是自然日：日历由 data 服务的只读 port 提供
// （本仓不直连 `market.*`，也不自己造日历）。
//
// `PurgeDays` / `EmbargoDays` 是训练段与测试段之间的泄漏隔离带（V-27.P2，
// 2026-12-01 起**必填且合计 ≥1**）：`PurgeDays` 从训练段尾部切除（重叠标签的
// 保护区），`EmbargoDays` 让测试段再往后空出。没有隔离带的滚动前向报告不能当
// 样本外证据，所以这里不接受「没配」也不接受「两项皆 0」。
type WindowConfig struct {
	TrainDays    int
	TestDays     int
	StepDays     int
	MinTrainDays int
	PurgeDays    int
	EmbargoDays  int
}

// Gap 返回训练末尾与测试开头之间必须空出的交易日总数。
func (c WindowConfig) Gap() int { return c.PurgeDays + c.EmbargoDays }

// DefaultWindowConfig 是「窗口字段未提供」时的生效参数：训练 250 / 验证 60 /
// 步长 60 个交易日（MinTrainDays 留 0，由 Normalize 补成 TrainDays/2 = 125）。
//
// **隔离带不在默认值里**：它没有「合理的默认」——`0` 表示「没有隔离带」，而
// 没有隔离带的 WFA 报告不能当样本外证据。默认值只能来自调用方显式给出的
// `purge_embargo`，`Normalize` 对合计 0 一律拒。
//
// 这些数值不是本仓发明的：`tellurion-contracts v0.17.0` 的 AD-5 裁决写明
// 「`nil` = 未提供 ⇒ 引擎按默认（250/60/60），显式 `0` / 负数 ⇒ 400」，而窗口
// 切分在本仓，所以默认必须落在这里——否则「省略字段」会直接撞上 Normalize 的
// `train_days must be positive`，等于把「未提供」与「填了 0」判成同一种输入，
// 那正是 AD-5 要废止的口径。
//
// 三个长度都显式给出，**不靠零值兜底**：零值恰好是「显式 0」的表示，用它兜底
// 就是「0 = 取默认」换了个写法。
func DefaultWindowConfig() WindowConfig {
	return WindowConfig{TrainDays: 250, TestDays: 60, StepDays: 60}
}

// Normalize 补默认值并校验。MinTrainDays 为空（0）= TrainDays/2，
// 与 core 的 RunWalkForward 一致；StepDays 必须为正——core 里「StepDays==0
// 表示 expanding window」的分支在参数校验之后永远不可达，本仓不复制这段死代码。
func (c WindowConfig) Normalize() (WindowConfig, error) {
	if c.TrainDays <= 0 {
		return c, invalidf("train_days must be positive")
	}
	if c.TestDays <= 0 {
		return c, invalidf("test_days must be positive")
	}
	if c.StepDays <= 0 {
		return c, invalidf("step_days must be positive")
	}
	if c.MinTrainDays < 0 {
		return c, invalidf("min_train_days must not be negative")
	}
	if c.MinTrainDays == 0 {
		c.MinTrainDays = c.TrainDays / 2
	}
	if c.MinTrainDays > c.TrainDays {
		return c, invalidf("min_train_days (%d) exceeds train_days (%d)", c.MinTrainDays, c.TrainDays)
	}
	if c.PurgeDays < 0 {
		return c, invalidf("purge_days must not be negative")
	}
	if c.EmbargoDays < 0 {
		return c, invalidf("embargo_days must not be negative")
	}
	// 隔离带合计 0 = 没有隔离带。这不是「没填」的问题：父作业载荷已由契约的
	// `ParentWalkForwardRequest.Validate` 强制必填，能走到这里还是 0 说明调用方
	// 显式传了 0/0 —— 静默按 0 切窗正是历史缺陷（折间 gap=0 却自称样本外）。
	if c.Gap() < 1 {
		return c, invalidf("purge_days + embargo_days must be >= 1 (没有隔离带的 walk-forward 不能当样本外证据)")
	}
	// 与 core 的 buildWindowsWithGap 同一判据：purge 吃掉整个训练窗 ⇒ 没有
	// 训练样本可拟合，不切窗（core 在这里也是 fail-loud，而不是静默跳过）。
	if c.PurgeDays >= c.TrainDays {
		return c, invalidf("purge_days (%d) must be less than train_days (%d)", c.PurgeDays, c.TrainDays)
	}
	if c.TrainDays > math.MaxInt-c.TestDays {
		return c, invalidf("train_days + test_days overflows")
	}
	return c, nil
}

// SplitWindows 把交易日切成滚动窗口。
//
// 口径**以 core 的 `buildWindowsWithGap` 为准**（core 是窗锁与证据的裁定方，
// 编排只负责切出与它逐折相同的窗口，不自立第二套口径）：
//   - 只生成**完整**窗口：窗口跨度 TrainDays + Gap() + TestDays 个交易日；
//   - 隔离带是**两段**，不是一段：`purge_days` 从训练段尾部切除（重叠标签的
//     保护区），`embargo_days` 让验证段再往后空出。所以
//     `train_end = 窗口起点 + train_days - purge_days - 1`、
//     `test_start = 窗口起点 + train_days + embargo_days`；
//     两者合起来的空档仍是 `purge_days + embargo_days` 个交易日。
//     2026-12-01 之前这里写的是 `test_start = train_end + 1 + (purge+embargo)`，
//     训练段不裁、隔离带全压在测试段前面 —— 与 core 切出的折在 purge>0 时
//     必然分叉，父作业只能回 `window_lock_mismatch`；
//   - `purge_days >= train_days` 直接拒（训练窗被吃光），与 core 同一判据；
//   - 窗口起点每次前进 StepDays 个交易日，允许窗口之间留空档；
//   - 训练段实际长度是 `train_days - purge_days`，小于 MinTrainDays 的窗口
//     跳过（与 core 的 `continue` 一致）；
//   - 末尾不足一个完整窗口的交易日不生成半窗（契约没有授权 partial test）。
//
// 日历必须严格递增（无重复、无乱序）；不满足就是上游违约，fail-loud，
// 不在这里偷偷排序——排序会掩盖 data 服务的数据缺口。
func SplitWindows(days []time.Time, cfg WindowConfig) ([]Window, error) {
	cfg, err := cfg.Normalize()
	if err != nil {
		return nil, err
	}
	normalized, err := normalizeCalendar(days)
	if err != nil {
		return nil, err
	}

	need := cfg.TrainDays + cfg.Gap() + cfg.TestDays
	if len(normalized) < need {
		return nil, invalidf("insufficient trading days: need at least %d (train %d + gap %d + test %d), got %d",
			need, cfg.TrainDays, cfg.Gap(), cfg.TestDays, len(normalized))
	}

	var out []Window
	for start := 0; start+need <= len(normalized); {
		trainEnd := start + cfg.TrainDays - 1
		trainCut := trainEnd - cfg.PurgeDays
		testStart := trainEnd + 1 + cfg.EmbargoDays
		testEnd := testStart + cfg.TestDays - 1

		// 训练段被 purge 裁短后仍要满足 MinTrainDays；不满足就跳过这一折，
		// 与 core 的 `continue` 同口径（折号只数真正产出的窗口）。
		if trainCut-start+1 >= cfg.MinTrainDays {
			out = append(out, Window{
				Index:      len(out) + 1,
				TrainStart: normalized[start],
				TrainEnd:   normalized[trainCut],
				TestStart:  normalized[testStart],
				TestEnd:    normalized[testEnd],
			})
		}

		// 先判再进位：step_days 是客户端可控值，直接 `start += step` 在
		// 接近 math.MaxInt 时会溢出成负数，下一次索引就 panic。
		if cfg.StepDays > len(normalized)-start {
			break
		}
		start += cfg.StepDays
	}
	if len(out) == 0 {
		return nil, invalidf("no walk-forward windows could be generated")
	}
	return out, nil
}

// ExpandWalkForward 把窗口切成子 run：每个窗口两条（train / test），
// 都从 base_run_spec **原样派生**，只替换 `start_date` / `end_date`。
//
// 不丢 kernel / fill_timing / seed / strategy_params / strategy_ref——这些是
// 同一实验的输入身份，窗口只改时间区间（docs/ARCHITECTURE.md §9.3）。
// 子 run 顺序按窗口升序、窗内 train 在前 test 在后，与父报告的行序一致。
func ExpandWalkForward(base json.RawMessage, cfg WindowConfig, days []time.Time) ([]Child, error) {
	baseObj, err := RunSpecObject(base)
	if err != nil {
		return nil, err
	}
	windows, err := SplitWindows(days, cfg)
	if err != nil {
		return nil, err
	}

	out := make([]Child, 0, len(windows)*2)
	for i := range windows {
		win := windows[i]
		train, err := deriveWindowRun(baseObj, win.TrainStart, win.TrainEnd)
		if err != nil {
			return nil, err
		}
		test, err := deriveWindowRun(baseObj, win.TestStart, win.TestEnd)
		if err != nil {
			return nil, err
		}
		// 两条子 run 各持一份窗口副本：共享指针会让调用方改一个子 run 的
		// 窗口时意外改到另一条。
		trainWin, testWin := win, win
		next := len(out) + 1
		out = append(out,
			Child{Kind: ChildTrain, Index: next, Request: train, Window: &trainWin},
			Child{Kind: ChildTest, Index: next + 1, Request: test, Window: &testWin},
		)
	}
	return out, nil
}

// deriveWindowRun 复制 base 并只替换日期两键。
func deriveWindowRun(base map[string]json.RawMessage, start, end time.Time) (json.RawMessage, error) {
	obj := cloneObject(base)
	obj["start_date"] = jsonString(start.Format(DateLayout))
	obj["end_date"] = jsonString(end.Format(DateLayout))
	return marshalObject(obj)
}

// normalizeCalendar 取每个时间戳的**日历日**（不看时区换算），校验严格递增。
//
// 用时间戳自己的年月日，而不是 `.UTC()`：data 服务若返回带偏移的午夜
// （如 `2026-01-02T00:00:00+08:00`），UTC 换算会把它变成前一天。
func normalizeCalendar(days []time.Time) ([]time.Time, error) {
	out := make([]time.Time, len(days))
	for i, d := range days {
		out[i] = time.Date(d.Year(), d.Month(), d.Day(), 0, 0, 0, 0, time.UTC)
		if i > 0 && !out[i].After(out[i-1]) {
			return nil, invalidf("trading calendar must be strictly increasing: %s <= %s",
				out[i].Format(DateLayout), out[i-1].Format(DateLayout))
		}
	}
	return out, nil
}
