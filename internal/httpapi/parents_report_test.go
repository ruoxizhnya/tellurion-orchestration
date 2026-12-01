package httpapi

// 父作业报告写回的 HTTP 腿（V-27.P3 读面）。
//
// 钉四件事：
//   - 读面写回后，`GET /api/runs/parents/{id}` 能给出同一对坐标（写与读同源）；
//   - 同值重放 200（读面重试不该被 409 挡住），换一份 409 `report_conflict`；
//   - 缺一个字段 400 且点名（只有地址无法核对内容，只有指纹取不到内容）；
//   - 未知父作业 404 `parent_not_found`。

import (
	"encoding/json"
	"net/http"
	"testing"

	"tellurion-orchestration/internal/queue"
)

const (
	httpReportRef  = "analysis://reports/wf-parent.json"
	httpReportHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

func reportBody(ref, hash string) string {
	raw, err := json.Marshal(parentReportBody{ReportRef: ref, ReportHash: hash})
	if err != nil {
		panic(err)
	}
	return string(raw)
}

// submitBatchParentForReport 提交一条 batch 父作业并返回其 id。
func submitBatchParentForReport(t *testing.T, s *Server) string {
	t.Helper()
	code, resp := do(t, s, "POST", "/api/runs/parents", batchParentBody("report-key-1"))
	if code != http.StatusAccepted {
		t.Fatalf("submit: status = %d (body %s)", code, resp)
	}
	return decodeParentSubmit(t, resp).ParentJobID
}

func TestSetParentReport_WritesAndReadsBack(t *testing.T) {
	s, _, _ := newParentServer(t)
	id := submitBatchParentForReport(t, s)

	code, resp := do(t, s, "PATCH", "/api/runs/parents/"+id+"/report", reportBody(httpReportRef, httpReportHash))
	if code != http.StatusOK {
		t.Fatalf("PATCH: status = %d (body %s)", code, resp)
	}
	var ack parentReportAck
	if err := json.Unmarshal([]byte(resp), &ack); err != nil {
		t.Fatalf("ack: %v (%s)", err, resp)
	}
	if ack.ParentJobID != id || ack.ReportRef != httpReportRef || ack.ReportHash != httpReportHash {
		t.Fatalf("ack = %+v", ack)
	}

	// 读面同源：GET 给出的就是刚写进去的那一对。
	code, resp = do(t, s, "GET", "/api/runs/parents/"+id, "")
	if code != http.StatusOK {
		t.Fatalf("GET: status = %d (body %s)", code, resp)
	}
	var view map[string]any
	if err := json.Unmarshal([]byte(resp), &view); err != nil {
		t.Fatalf("view: %v (%s)", err, resp)
	}
	if view["report_ref"] != httpReportRef || view["report_hash"] != httpReportHash {
		t.Fatalf("GET view report = %v / %v", view["report_ref"], view["report_hash"])
	}
	// 落报告不得动摇父作业的身份与锁判据（batch 恒 unlocked）。
	if view["plan_hash"] == "" || view["oos_status"] != queue.ParentOOSUnlocked {
		t.Fatalf("落报告改动了父视图: %s", resp)
	}
}

func TestSetParentReport_ReplayAndConflict(t *testing.T) {
	s, _, _ := newParentServer(t)
	id := submitBatchParentForReport(t, s)
	path := "/api/runs/parents/" + id + "/report"

	if code, resp := do(t, s, "PATCH", path, reportBody(httpReportRef, httpReportHash)); code != http.StatusOK {
		t.Fatalf("首次写入: %d (body %s)", code, resp)
	}
	// 同值重放 → 200（幂等）。
	if code, resp := do(t, s, "PATCH", path, reportBody(httpReportRef, httpReportHash)); code != http.StatusOK {
		t.Fatalf("同值重放: %d (body %s)", code, resp)
	}
	// 换指纹 → 409 report_conflict（不覆盖）。
	code, resp := do(t, s, "PATCH", path, reportBody(httpReportRef, "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"))
	if code != http.StatusConflict {
		t.Fatalf("换一份报告: status = %d, want 409 (body %s)", code, resp)
	}
	if !contains(resp, `"code":"report_conflict"`) {
		t.Fatalf("409 的 code 必须是 report_conflict：%s", resp)
	}
}

func TestSetParentReport_RejectsMissingPair(t *testing.T) {
	s, _, _ := newParentServer(t)
	id := submitBatchParentForReport(t, s)
	path := "/api/runs/parents/" + id + "/report"

	for name, body := range map[string]string{
		"两项皆空":        `{"report_ref":"","report_hash":""}`,
		"只有地址":        `{"report_ref":"analysis://reports/x.json"}`,
		"只有指纹":        `{"report_hash":"` + httpReportHash + `"}`,
		"地址没有 scheme": `{"report_ref":"reports/x.json","report_hash":"` + httpReportHash + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			code, resp := do(t, s, "PATCH", path, body)
			if code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (body %s)", code, resp)
			}
			// 报文要点名出问题的字段（400 的用途就是让写的人知道改哪个）。
			if !contains(resp, "report_ref") {
				t.Fatalf("400 必须点名 report_ref：%s", resp)
			}
		})
	}
}

func TestSetParentReport_UnknownParentIs404(t *testing.T) {
	s, _, _ := newParentServer(t)
	code, resp := do(t, s, "PATCH", "/api/runs/parents/no-such-parent/report",
		reportBody(httpReportRef, httpReportHash))
	if code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 (body %s)", code, resp)
	}
	if !contains(resp, "parent_not_found") {
		t.Fatalf("404 的 code 必须是 parent_not_found：%s", resp)
	}
}
