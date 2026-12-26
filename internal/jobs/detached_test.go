package jobs

import (
	"testing"
	"time"
)

// TestDetachedModels は AI が無くても所有者だけが照会・取消でき、期限後に再送情報も消えることを確認する。
func TestDetachedModels(t *testing.T) {
	repo := NewMemoryStore()
	first, failure := repo.enqueue(7, "old", "id", "ja", "image/png", []byte{1})
	if failure.Code != "" {
		t.Fatal(failure)
	}
	svc := NewServiceWithModels(t.Context(), nil, nil, repo)

	// 入口の予約と直接の業務呼び出しを別々に拒否し、新たな受付・翻訳枠を残さない。
	const disabled = "TEMPORARILY_UNAVAILABLE"
	if release, f := svc.ReserveUpload(); release != nil || f.Code != disabled {
		t.Fatal("upload admitted without OCR")
	}
	if _, f := svc.Enqueue(7, "new", "id", "ja", "image/png", []byte{2}); f.Code != disabled {
		t.Fatal("queued without OCR")
	}
	if _, f := svc.Translate(t.Context(), 7, Translation{}); f.Code != disabled || len(svc.windows) != 0 {
		t.Fatal("translation budget consumed")
	}

	// 他人の操作で結果を変えず、本人の取消だけが画像と結果予約を解放する。
	if _, f := svc.Inspect(8, first.ID, true); f.Code != "NOT_FOUND" {
		t.Fatal("foreign cancellation")
	}
	if v, f := svc.Inspect(7, first.ID, false); f.Code != "" || v.Status != "QUEUED" {
		t.Fatal("unavailable existing ticket")
	}
	if v, f := svc.Inspect(7, first.ID, true); f.Code != "" || v.Status != "CANCELED" {
		t.Fatal("owner cancellation failed")
	}
	repo.mu.Lock()
	retained := len(repo.replays) == 1 && repo.usedBytes == 0 && repo.jobs[first.ID].image == nil
	repo.mu.Unlock()
	if !retained {
		t.Fatal("unexpected retention after cancel")
	}

	// 実時間を待たず有効期限を越え、照会と再送の両索引を確認する。
	repo.prune(first.Expires.Add(time.Second), false)
	repo.mu.Lock()
	defer repo.mu.Unlock()
	if len(repo.jobs) != 0 || len(repo.replays) != 0 {
		t.Fatal("expired data retained")
	}
}
