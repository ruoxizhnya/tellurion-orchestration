package httpapi

// V3 M2 T3（2026-12-07）· 策略晋级账本的 HTTP 面。
//
//   - `POST /api/promotions/reviews`：入账一条复核声明（contracts review.Attestation
//     + 可选有限期分离例外）。写入口只做传输：形状与角色分离全在 internal/promotion。
//   - `POST /api/promotions/transitions`：执行一次晋级迁移（先判边与准入，再落账）。
//   - `GET /api/promotions/{definition_hash}`：当前态 + 全部迁移历史 + 各身份最新
//     复核摘要。
//
// 三条路由只在「研究账本 + 证据门 + 晋级账本」三件装配齐时注册（同 T2 风格）：
// 迁移门禁要聚 bundle（缺一半装配就会把「读不到」伪装成「没有证据」），注册一个
// 永远答不对的面比 404 更难查。

import (
	"net/http"

	cp "github.com/ruoxizhnya/tellurion-contracts/promotion"
	rv "github.com/ruoxizhnya/tellurion-contracts/review"

	"tellurion-orchestration/internal/promotion"
)

// recordPromotionReview 入账复核声明：201 新建 / 200 幂等命中（同 review_id 同载荷）。
func (s *Server) recordPromotionReview(w http.ResponseWriter, r *http.Request) {
	var body struct {
		rv.Attestation
		// Exception 是 C-4 的有限期分离例外（reason + expires_at，过期即拒）；
		// 例外事实由服务层落账留痕。
		Exception *promotion.RoleException `json:"exception,omitempty"`
	}
	if err := decodeBody(w, r, &body); err != nil {
		writeInvalidParams(w, err)
		return
	}
	created, err := s.promo.RecordReview(r.Context(), body.Attestation, body.Exception)
	if err != nil {
		writeError(w, err)
		return
	}
	code := http.StatusCreated
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{"created": created, "review_id": body.ReviewID})
}

// applyPromotionTransition 执行晋级迁移：201 新建 / 200 幂等命中（同 transition_hash）。
func (s *Server) applyPromotionTransition(w http.ResponseWriter, r *http.Request) {
	var req promotion.TransitionRequest
	if err := decodeBody(w, r, &req); err != nil {
		writeInvalidParams(w, err)
		return
	}
	transition, created, err := s.promo.ApplyTransition(r.Context(), req)
	if err != nil {
		writeError(w, err)
		return
	}
	code := http.StatusCreated
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{"created": created, "transition": transition})
}

// promotionView 是读面的响应体：当前态（派生，不物化）+ 全部迁移历史 + 各身份
// 最新复核摘要。
type promotionView struct {
	DefinitionHash string                       `json:"definition_hash"`
	LadderVersion  string                       `json:"ladder_version"`
	CurrentStage   string                       `json:"current_stage"`
	History        []promotion.TransitionRecord `json:"history"`
	LatestReviews  []promotion.ReviewSummary    `json:"latest_reviews"`
}

// getPromotion 读该定义的晋级状态（未知定义不是 404：`draft` 是真实状态——
// 还没进阶梯的策略本来就没有迁移行）。
func (s *Server) getPromotion(w http.ResponseWriter, r *http.Request) {
	definitionHash := r.PathValue("definition_hash")
	stage, history, err := s.promo.CurrentStage(r.Context(), definitionHash)
	if err != nil {
		writeError(w, err)
		return
	}
	reviews, err := s.promo.LatestReviews(r.Context(), definitionHash)
	if err != nil {
		writeError(w, err)
		return
	}
	if history == nil {
		history = []promotion.TransitionRecord{}
	}
	if reviews == nil {
		reviews = []promotion.ReviewSummary{}
	}
	writeJSON(w, http.StatusOK, promotionView{
		DefinitionHash: definitionHash,
		LadderVersion:  cp.LadderVersion,
		CurrentStage:   string(stage),
		History:        history,
		LatestReviews:  reviews,
	})
}
