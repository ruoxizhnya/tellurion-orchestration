package queue

// 父作业报告指针的内存实现腿（V-27.P3 读面）。
//
// PG 实现跑同一批语义断言（internal/pgstore/parents_report_test.go）：这里的判据
// 是「口径」，那边证明的是「SQL 没绕过口径」。

import (
	"context"
	"errors"
	"testing"
)

const (
	reportRef  = "analysis://reports/wf-1.json"
	reportHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
)

func TestMemoryParents_ReportRoundTrip(t *testing.T) {
	ctx := context.Background()
	m := NewMemoryParents()
	parent, _, err := m.EnqueueParent(ctx, testParent("report-1", `{"kind":"batch","units":1}`, 1))
	if err != nil {
		t.Fatal(err)
	}
	if parent.ReportRef != "" || parent.ReportHash != "" {
		t.Fatalf("新父记录不该带报告坐标: %q/%q", parent.ReportRef, parent.ReportHash)
	}

	got, err := m.SetParentReport(ctx, parent.ID, reportRef, reportHash)
	if err != nil {
		t.Fatalf("SetParentReport: %v", err)
	}
	if got.ReportRef != reportRef || got.ReportHash != reportHash {
		t.Fatalf("写回 = %q/%q", got.ReportRef, got.ReportHash)
	}

	// 同值重放幂等：读面重试不该被 409 挡住。
	if _, err := m.SetParentReport(ctx, parent.ID, reportRef, reportHash); err != nil {
		t.Fatalf("同值重放必须幂等，得到 %v", err)
	}

	// 换一份报告：不覆盖（覆盖等于把两份报告并成一份）。
	if _, err := m.SetParentReport(ctx, parent.ID, reportRef+".v2", reportHash); !errors.Is(err, ErrReportConflict) {
		t.Fatalf("err = %v, want ErrReportConflict", err)
	}
	back, err := m.GetParent(ctx, parent.ID)
	if err != nil {
		t.Fatal(err)
	}
	if back.ReportRef != reportRef || back.ReportHash != reportHash {
		t.Fatalf("被拒的写入改动了值: %q/%q", back.ReportRef, back.ReportHash)
	}
}

func TestMemoryParents_ReportUnknownParent(t *testing.T) {
	m := NewMemoryParents()
	if _, err := m.SetParentReport(context.Background(), "nope", reportRef, reportHash); !errors.Is(err, ErrParentNotFound) {
		t.Fatalf("err = %v, want ErrParentNotFound", err)
	}
}

// TestValidateReportPointer 钉住这一对坐标的判据本体（两个实现共用）。
func TestValidateReportPointer(t *testing.T) {
	if err := ValidateReportPointer("", ""); err != nil {
		t.Fatalf("两项皆空 = 「还没有报告」，不该报错：%v", err)
	}
	for pair, why := range map[[2]string]string{
		{reportRef, ""}:                "只有地址没有指纹 ⇒ 取到的东西无法核对",
		{"", reportHash}:               "只有指纹没有地址 ⇒ 没人取得到内容",
		{"reports/x.json", reportHash}: "裸路径在不同部署里指向不同东西",
		{"/abs/path", reportHash}:      "没有 scheme",
		{"a b://x", reportHash}:        "指针里有空白",
		{reportRef, "short"}:           "指纹长度不对",
		{reportRef, "0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF"}: "指纹必须小写",
		{reportRef, "zzzz456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"}: "指纹必须 hex",
	} {
		if err := ValidateReportPointer(pair[0], pair[1]); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("%q/%q (%s): err = %v, want ErrInvalidInput", pair[0], pair[1], why, err)
		}
	}
	// 对照腿：一对自洽的坐标必须放行（判据不是「一律拒绝」）。
	if err := ValidateReportPointer(reportRef, reportHash); err != nil {
		t.Fatalf("自洽的一对必须放行：%v", err)
	}
}

// TestPrepareParent_RejectsHalfReportPointer 钉住「写父记录时也不能只带一半坐标」：
// 不自洽的坐标落库后，读的人会拿到一个取不到 / 无法核对的报告。
func TestPrepareParent_RejectsHalfReportPointer(t *testing.T) {
	rec := testParent("report-half", `{"kind":"batch","units":1}`, 1)
	rec.ReportRef = reportRef
	if _, _, err := PrepareParent(rec); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("err = %v, want ErrInvalidInput", err)
	}
}
