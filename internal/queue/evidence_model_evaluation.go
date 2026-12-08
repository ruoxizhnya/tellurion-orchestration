package queue

// `kind=model_evaluation` 的载荷形状与校验（V3 M4 T3，设计 §5.4 / §7 / D-3 / D-7）。
//
// 载荷就是 contracts `model.ModelEvaluation` 原文——包括内容派生的 `content_hash`。
// 为什么不折成摘要：一条评估结论本身就是一份可复核的事实（预注册协议 / 基线 /
// OOS 指标 / 扣费后增量 / 四值裁决），折摘要会让「判不了」与「没判」再次无法区分。
//
// 三条纪律落在这里：
//   - **严格解码**：走 `model.ParseModelEvaluation`（`DisallowUnknownFields` + 尾部检查 +
//     `Validate` 复算指纹）。`passed` 缺扣费后增量、`unavailable` 带数值、未知裁决值
//     都在契约门被拒——本仓不复刻第二套阈值。
//   - **主体自洽**：主体是策略定义（`subject_kind=definition`），`subject_id` 必须是
//     合法的 64 位小写 hex。
//   - **不重算指标**（ADR-048）：指标权威在 core、扣费后增量报告归 analytics；本函数
//     只回答「这份载荷够不够格当一条评估证据」，不校验也不重算任何数字。

import (
	"encoding/json"
	"fmt"

	"github.com/ruoxizhnya/tellurion-contracts/model"
)

// validateModelEvaluationPayload 钉住一条评估证据：契约形状 + 定义主体形状。
//
// `ParseModelEvaluation` 已经拒绝未知字段、非法 verdict / 数值耦合、不可寻址的
// `baseline_ref` / `protocol_ref`、以及自报的 `content_hash`；这里只剩两件事：
// 载荷必须解得出，主体必须是可用的定义身份。
func validateModelEvaluationPayload(subjectID string, raw json.RawMessage) error {
	if _, err := model.ParseModelEvaluation(raw); err != nil {
		return fmt.Errorf("%w: model_evaluation 与 model.ModelEvaluation 形状不符：%v", ErrInvalidInput, err)
	}
	if !isLowerHex(subjectID, 64) {
		return fmt.Errorf("%w: model_evaluation subject_id %q must be the strategy definition_hash (64 lowercase hex)",
			ErrInvalidInput, subjectID)
	}
	return nil
}

// isLowerHex 报告 s 是否恰为 length 位小写 hex（定义主体 / 制品身份的形状判据）。
//
// 与 research 侧的 definition_hash 校验同一条形状（64 位小写 hex），但这里不 import
// 上层包：queue 是最底层 port，反向依赖会让分层倒挂。
func isLowerHex(s string, length int) bool {
	if len(s) != length {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
