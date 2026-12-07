package jobs

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

// TestCancellationAndExpiry は取消とTTLが実行中の古い結果にも優先することを検証する。
func TestCancellationAndExpiry(t *testing.T) {
	// 準備: 実行中の画像、アカウントに束縛された再送キーを作る。
	jobs := NewMemoryStore()
	parent, stop := context.WithCancel(context.Background())
	defer stop()
	image := []byte("synthetic-image")
	saved, failure := jobs.enqueue(100, "key", "image-id", "ja", "image/png", image)
	if failure != (Failure{}) {
		t.Fatalf("enqueue: %v", failure)
	}
	if diff, failure := jobs.enqueue(100, "key", "other-image-id", "ja", "image/png", image); failure.Code != "IDEMPOTENCY_CONFLICT" || diff.ID != "" {
		t.Fatalf("conflicting replay: %+v %+v", diff, failure)
	}
	claim := jobs.claim(parent, saved.ID)
	if claim == nil {
		t.Fatal("expected a running claim")
	}

	// 実行: 所有者が取消後、ワーカーに遅い結果が戻る。
	if _, failure := jobs.get(100, saved.ID, true); failure.Code != "" {
		t.Fatalf("cancel: %v", failure)
	}
	if claim.ctx.Err() != context.Canceled {
		t.Fatalf("claim context: %v", claim.ctx.Err())
	}
	jobs.complete(parent, claim, json.RawMessage("{\"ok\":true}"), "")
	clear(claim.image)

	// 検証: 結果は復活せず、期限後はIDとその再送記録をともに失う。
	view, failure := jobs.get(100, saved.ID, false)
	if failure.Code != "" || view.Status != "CANCELED" || view.Result != nil {
		t.Fatalf("late result: %+v %+v", view, failure)
	}
	if _, failure := jobs.get(101, saved.ID, false); failure.Code != "NOT_FOUND" {
		t.Fatalf("foreign read: %v", failure)
	}
	jobs.prune(saved.Expires.Add(time.Second), false)
	if _, failure := jobs.get(100, saved.ID, false); failure.Code != "NOT_FOUND" || len(jobs.replays) != 0 {
		t.Fatalf("pruned ticket or replay survived: %v", failure)
	}
}

// TestDeadlineWipesQueuedInput は実行されない画像が締切後に残らないことを検証する。
func TestDeadlineWipesQueuedInput(t *testing.T) {
	// ワーカーが引き受けていない画像の受付を作る。
	jobs := NewMemoryStore()
	saved, failure := jobs.enqueue(100, "key", "image-id", "ja", "image/png", []byte("temporary"))
	if failure.Code != "" {
		t.Fatalf("enqueue: %v", failure)
	}

	// 受付の保持期限より先に、実行期限が切れた時点を観測する。
	jobs.prune(time.Now().Add(jobDeadline+time.Second), false)

	// 照会可能な失敗状態は残し、モデルに渡す前の画像だけを破棄していることを確認する。
	view, failure := jobs.get(100, saved.ID, false)
	if failure.Code != "" ||
		view.Status != "FAILED" ||
		view.ErrorCode == nil ||
		*view.ErrorCode != "OCR_DEADLINE_EXCEEDED" ||
		jobs.jobs[saved.ID].image != nil {
		t.Fatalf("deadline did not discard input: %+v %+v", view, failure)
	}
}
