package research

// C1（真实 owner 联调）：replay 前的票池成员解析门。
//
// 设计口径（source/02 §3.4 / §6.1，data 仓 internal/universe）：
//   - 研究票池的解析**永远**是 retrospective_replay / research_only /
//     pit_assertion=not_asserted / pit_eligible=false —— 它不冒充 PIT；
//   - 缺 listing 数据 ⇒ 成员 unavailable、整份解析 incomplete ⇒ replay 拒绝
//     （ErrUniverseUnavailable），不得默认放行；
//   - **不得**复用 data `ResolveUniverse` 的显式 symbols 路径（那条对显式
//     symbols 恒返回 PITEligible=true，是生产路径，不是研究路径）。本包只消费
//     data 研究端点 `POST /internal/research/universes/{id}/{version}/resolve`
//     的返回，并在消费侧再核一遍四个旗标——owner 说自己是研究档还不够，
//     消费方必须自己拒绝非研究档（防「换了个端点就冒充 PIT」）。
//
// 本文件只定义**消费视图**：data 的 Resolution 字段全集（members 逐票明细等）
// 不复制——编排只需要身份、旗标、状态与 symbols 这一个判据面。

import (
	"context"
	"encoding/json"
	"fmt"
)

// 解析状态词表（owner = data；本包只比对，不定义第二份语义）。
// data 的 `incomplete` 档不需要常量：判据是「必须 ok」，其余一律拒绝。
const resolutionStatusOK = "ok"

// UniverseResolution 是 data 研究解析端点的消费视图（json tag 与 data 的
// `internal/universe.Resolution` wire 逐字段对齐；未列出的字段被忽略）。
type UniverseResolution struct {
	UniverseID          string   `json:"universe_id"`
	Version             string   `json:"version"`
	ContentHash         string   `json:"content_hash"`
	AsOf                string   `json:"as_of"`
	PITAssertion        string   `json:"pit_assertion"`
	PITEligible         bool     `json:"pit_eligible"`
	RegistrationMode    string   `json:"registration_mode"`
	EvidenceEligibility string   `json:"evidence_eligibility"`
	Status              string   `json:"status"`
	Symbols             []string `json:"symbols"`
	UnavailableCount    int      `json:"unavailable_count"`
}

// UniverseMemberResolver 是 replay 前的成员解析门。
//
// asOf 取自协议冻结的 `base_run_spec.start_date`（replay 请求没有日期字段，
// 不存在调用方覆盖 as_of 的路径）。返回错误必须是本包哨兵之一，HTTP 层据此
// 折错误码；实现不得把「读不到」伪装成「空票池通过」。
type UniverseMemberResolver interface {
	ResolveMembers(ctx context.Context, ref ObjectRef, asOf string) (*UniverseResolution, error)
}

// validateResearchResolution 是消费侧的研究档判据（C1 第 3/4/5 条）。
//
// 判定顺序：身份（id/version/as_of/hash）→ 研究旗标 → 完整性。
// 任何一步不过都拒绝 replay；**没有**「缺数据先跑起来」的分支。
func validateResearchResolution(res *UniverseResolution, ref ObjectRef, asOf string) error {
	if res == nil {
		return fmt.Errorf("%w: owner returned no resolution", ErrUniverseResolverUnavailable)
	}
	if res.UniverseID != ref.ID || res.Version != ref.Version || res.AsOf != asOf {
		// owner 回了一份别的坐标：与 ownerclient.Resolve 的身份漂移同口径，
		// 不许拿它顶替（隐式解析是设计 §3.4 的禁忌）。
		return fmt.Errorf("%w: universe wanted %s/%s as_of %s, owner returned %s/%s as_of %s",
			ErrRefNotFound, ref.ID, ref.Version, asOf, res.UniverseID, res.Version, res.AsOf)
	}
	if res.ContentHash != ref.ContentHash {
		return fmt.Errorf("%w: universe %s/%s is %s, got %s",
			ErrRefHashMismatch, ref.ID, ref.Version, res.ContentHash, ref.ContentHash)
	}
	if res.PITEligible || res.PITAssertion != PITNotAsserted ||
		res.RegistrationMode != string(RegistrationRetrospectiveReplay) ||
		res.EvidenceEligibility != string(EligibilityResearchOnly) {
		return fmt.Errorf("%w: universe %s/%s returned pit_eligible=%t pit_assertion=%s mode=%s eligibility=%s",
			ErrUniverseNotResearchOnly, ref.ID, ref.Version,
			res.PITEligible, res.PITAssertion, res.RegistrationMode, res.EvidenceEligibility)
	}
	if res.Status != resolutionStatusOK || res.UnavailableCount > 0 || len(res.Symbols) == 0 {
		// 缺 listing 数据 / 空票池：unavailable，不是「默认通过」。
		return fmt.Errorf("%w: universe %s/%s as_of %s status=%s unavailable=%d symbols=%d",
			ErrUniverseUnavailable, ref.ID, ref.Version, asOf,
			res.Status, res.UnavailableCount, len(res.Symbols))
	}
	return nil
}

// injectStockPool 把解析出的成员 symbols 写进 base run_spec 的 `stock_pool` 键。
//
// 为什么是注入而不是改 contracts：BaseRunSpec 是跨仓冻结形状（没有票池字段），
// core worker 信封的票池入口是 `stock_pool`；plan.ExpandWalkForward 对 base
// 只替换日期键、其余原样透传。map 重编码的键序是确定的（encoding/json 排序），
// 同一冻结协议 + 同一解析结果 ⇒ 同一份 base 字节。
func injectStockPool(base json.RawMessage, symbols []string) (json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(base, &obj); err != nil {
		return nil, fmt.Errorf("%w: base_run_spec is not a JSON object: %v", ErrInvalidInput, err)
	}
	pool, err := json.Marshal(symbols)
	if err != nil {
		return nil, fmt.Errorf("%w: stock_pool: %v", ErrInvalidInput, err)
	}
	obj["stock_pool"] = pool
	out, err := json.Marshal(obj)
	if err != nil {
		return nil, fmt.Errorf("%w: base_run_spec with stock_pool: %v", ErrInvalidInput, err)
	}
	return out, nil
}
