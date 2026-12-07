package research

// 报告证据的**定义归属**校验（V3 M2 T2，2026-12-07）。
//
// 背景：策略级报告证据（`batch_event_diff` / `investment_validation` /
// `technical_validation`）挂在 run 上，而报告裁决的是**某一版策略定义**。run 与定义
// 的绑定只记在 `run.research_trials.definition_hash`（M1 T6 的唯一记账值）。
// 写入侧若不比对，任何一条别人的报告都能挂到自己的 run 上、再被当成自己的结论去晋级。
//
// 三态（互斥，不得互相冒充）：
//   - 绑定存在且相等 ⇒ nil（放行）；
//   - 绑定存在但不等 ⇒ `ErrStrategyDefinitionMismatch`（409，换定义 = 换实验）；
//   - **查不到**（run 上没有任何 trial 行，或最新行的 `definition_hash` 是 M0 遗留
//     NULL）⇒ `ErrDefinitionUnbound`（409，身份缺失即拒，不得用空串 / 默认定义补）；
//   - **查不了**（store 没实现坐标查询 / 账本读失败）⇒ `ErrDefinitionReaderUnavailable`
//     （503）—— 这不是「未绑定」的结论，不能降级成它。
//
// 「最新」= 该 run 坐标上 attempt 最大的那一行（重试后旧 attempt 仍在账本里；绑定判据
// 跟最新一次执行，与 `RegistrationOf` 同口径）。绑定本身在 T6 里对同一
// `(protocol_hash, trial_id)` 是恒定的，所以这里不存在「读两次得出两个答案」的窗口。

import (
	"context"
	"fmt"
	"strings"
)

// AssertReportDefinition 校验「报告声明的定义身份 == 该 run 绑定的定义身份」。
//
// 只在写入报告类证据前调用（HTTP handler）；本函数不写任何东西，也不回填 NULL 行。
func (s *Service) AssertReportDefinition(ctx context.Context, runID, definitionHash string) error {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return fmt.Errorf("%w: run_id is required", ErrInvalidInput)
	}
	if err := ValidateDefinitionHash(definitionHash); err != nil {
		return err
	}
	lookup, ok := s.store.(CoordinateLookup)
	if !ok {
		return fmt.Errorf("%w: store %T does not expose coordinate lookup", ErrDefinitionReaderUnavailable, s.store)
	}
	trials, err := lookup.TrialsByCoordinates(ctx, []string{runID}, nil)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrDefinitionReaderUnavailable, err)
	}
	row, found := latestTrialOfRun(trials, runID)
	if !found {
		return fmt.Errorf("%w: run %s has no research trial row", ErrDefinitionUnbound, runID)
	}
	bound := strings.TrimSpace(row.DefinitionHash)
	if bound == "" {
		return fmt.Errorf("%w: trial %s#%d carries no definition_hash (M0 legacy NULL); it is not a bound definition",
			ErrDefinitionUnbound, row.TrialID, row.Attempt)
	}
	if bound != strings.TrimSpace(definitionHash) {
		return fmt.Errorf("%w: run %s is bound to definition %s, the report declares %s",
			ErrStrategyDefinitionMismatch, runID, bound, definitionHash)
	}
	return nil
}

// latestTrialOfRun 在坐标查询结果里取「主体 run == runID、attempt 最大」的一行。
//
// 坐标查询也会按 `parent_job_id` 命中（replay 行上两者都有），所以必须再按
// `RunID` 过滤一次：父作业那一行的 `run_id` 是空的，拿它当绑定会让所有子 run
// 共用同一条身份。
func latestTrialOfRun(trials []Trial, runID string) (Trial, bool) {
	var latest Trial
	found := false
	for _, t := range trials {
		if t.RunID != runID {
			continue
		}
		if !found || t.Attempt > latest.Attempt {
			latest, found = t, true
		}
	}
	return latest, found
}
