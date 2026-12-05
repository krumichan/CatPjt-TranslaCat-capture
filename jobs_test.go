package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestCancellationAndExpiry は取消とTTLが実行中の古い結果にも優先することを検証する。
func TestCancellationAndExpiry(t *testing.T) {
	// 準備: 実行中の画像、アカウントに束縛された再送キーを作る。
	jobs := newMemoryJobs()
	parent, stop := context.WithCancel(context.Background())
	defer stop()
	image := []byte("synthetic-image")
	saved, failure := jobs.enqueue(100, "key", "image-id", "ja", "image/png", image)
	if failure != (problem{}) {
		t.Fatalf("enqueue: %v", failure)
	}
	if diff, failure := jobs.enqueue(100, "key", "other-image-id", "ja", "image/png", image); failure.status != 409 || diff.ID != "" {
		t.Fatalf("conflicting replay: %+v %+v", diff, failure)
	}
	claim := jobs.claim(parent, saved.ID)
	if claim == nil {
		t.Fatal("expected a running claim")
	}

	// 実行: 所有者が取消後、ワーカーに遅い結果が戻る。
	if _, failure := jobs.get(100, saved.ID, true); failure.status != 0 {
		t.Fatalf("cancel: %v", failure)
	}
	if claim.ctx.Err() != context.Canceled {
		t.Fatalf("claim context: %v", claim.ctx.Err())
	}
	jobs.complete(parent, claim, json.RawMessage("{\"ok\":true}"), "")
	clear(claim.image)

	// 検証: 結果は復活せず、期限後はIDとその再送記録をともに失う。
	view, failure := jobs.get(100, saved.ID, false)
	if failure.status != 0 || view.Status != "CANCELED" || view.Result != nil {
		t.Fatalf("late result: %+v %+v", view, failure)
	}
	if _, failure := jobs.get(101, saved.ID, false); failure.status != 404 {
		t.Fatalf("foreign read: %v", failure)
	}
	jobs.prune(saved.Expires.Add(time.Second), false)
	if _, failure := jobs.get(100, saved.ID, false); failure.status != 404 || len(jobs.replays) != 0 {
		t.Fatalf("pruned ticket or replay survived: %v", failure)
	}
}

// TestSessionMiddlewareStopsHandler は認証エラーがGinの保護ハンドラーに進まないことを検証する。
func TestSessionMiddlewareStopsHandler(t *testing.T) {
	// 準備: 失敗する照合と、呼ばれてはいけない作業リポジトリを登録する。
	svc := &service{}
	handler := svc.routes(func(*http.Request) (int64, problem) { return 0, authRequired })
	request := httptest.NewRequest(http.MethodGet, api+"/ocr-jobs/aaaaaaaa-aaaa-4aaa-8aaa-000000000001", nil)
	response := httptest.NewRecorder()

	handler.ServeHTTP(response, request)

	if response.Code != http.StatusUnauthorized || response.Header().Get("Cache-Control") != "no-store" ||
		!strings.Contains(response.Body.String(), "\"errorCode\":\"AUTH_REQUIRED\"") {
		t.Fatalf("response: %d, %v, %s", response.Code, response.Header(), response.Body.String())
	}
}

// TestDeadlineWipesQueuedInput は実行されない画像が締切後に残らないことを検証する。
func TestDeadlineWipesQueuedInput(t *testing.T) {
	jobs := newMemoryJobs()
	saved, failure := jobs.enqueue(100, "key", "image-id", "ja", "image/png", []byte("temporary"))
	if failure.status != 0 {
		t.Fatalf("enqueue: %v", failure)
	}

	jobs.prune(time.Now().Add(jobDeadline+time.Second), false)

	view, failure := jobs.get(100, saved.ID, false)
	if failure.status != 0 || view.Status != "FAILED" || view.ErrorCode == nil ||
		*view.ErrorCode != "OCR_DEADLINE_EXCEEDED" || jobs.jobs[saved.ID].image != nil {
		t.Fatalf("deadline did not discard input: %+v %+v", view, failure)
	}
}
