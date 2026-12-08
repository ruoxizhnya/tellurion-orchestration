package queue

// `kind=revalidation_trigger` 的载荷形状与校验（V3 M3c T13，设计 §4.4 / §8.4 / D-5 / D-7）。
//
// 载荷就是 contracts `lifecycle.Trigger` 原文——包括内容派生的 `trigger_hash`。
// 为什么不折成摘要：一条记录本身就是「一次判据命中与否」的观测事实，八条全部入账
// （`not_fired` 也是合法记录）；折摘要会让「看过且没命中」与「没看」再次无法区分。
//
// 三条纪律落在这里：
//   - **严格解码**：走 `lifecycle.ParseTrigger`（`DisallowUnknownFields` + 尾部检查 +
//     `Validate` 复算指纹）；带 `to` 的报文在未知字段门就被拒——触发通道从形状上
//     承载不了状态迁移（设计 §4.3 规则 6）。
//   - **主体自洽**：载荷的 `definition_hash` 必须等于证据主体（同五维快照）。
//   - **不重算语义**：八类触发各自的判据与源归 orchestration 评估器 + core 只读端点；
//     本函数只回答「这份载荷够不够格当一条触发证据」。

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/ruoxizhnya/tellurion-contracts/lifecycle"
)

// validateRevalidationTriggerPayload 钉住一条触发证据：契约形状 + 定义主体自洽。
//
// `ParseTrigger` 已经拒绝未知字段（含 `to`）、非法 kind / state、不可寻址
// `source_ref`、`unavailable` 缺 `reason`、以及自报的 `trigger_hash`。
func validateRevalidationTriggerPayload(subjectID string, raw json.RawMessage) error {
	trigger, err := lifecycle.ParseTrigger(raw)
	if err != nil {
		return fmt.Errorf("%w: revalidation_trigger 与 lifecycle.Trigger 形状不符：%v", ErrInvalidInput, err)
	}
	if strings.TrimSpace(trigger.DefinitionHash) != subjectID {
		return fmt.Errorf("%w: trigger definition_hash %q does not match evidence subject %q",
			ErrInvalidInput, trigger.DefinitionHash, subjectID)
	}
	return nil
}
