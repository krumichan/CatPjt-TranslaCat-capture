package jobs

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"
)

// submit は所有者ごとに同じ合成画像を登録し、想定外の拒否で停止する。
func submit(t *testing.T, jobs *memoryJobs, owner int64, key string) Accepted {
	t.Helper()
	ticket, failure := jobs.enqueue(owner, key, "image", "ja", "image/png", []byte("crop"))
	if failure.Code != "" {
		t.Fatalf("owner %d: %+v", owner, failure)
	}
	return ticket
}

// expectLimit は拒否理由と秒単位の案内を確認し、拒否されたキーを消費させない。
func expectLimit(t *testing.T, jobs *memoryJobs, owner int64, reason, retry string) {
	t.Helper()
	_, failure := jobs.enqueue(owner, "blocked", "image", "ja", "image/png", []byte("crop"))
	if failure.Reason != reason || failure.RetryAfter != retry ||
		failure.Code != "RATE_LIMITED" || jobs.replays[replayKey{owner, "blocked"}] != nil {
		t.Fatalf("expected %s %s, got %+v", reason, retry, failure)
	}
}

// TestRetentionAndReplay は 256 件を超える小さい結果と再送を失効まで保持することを確認する。
func TestRetentionAndReplay(t *testing.T) {
	// 同時実行数を増やさず、同じ時刻に異なる所有者の作業を順に完了させる。
	jobs := NewMemoryStore()
	now := time.Now()
	jobs.now = func() time.Time { return now }
	var first Accepted
	for i := int64(1); i <= maxTickets; i++ {
		ticket := submit(t, jobs, i, "one")
		if i == 1 {
			first = ticket
		}
		claim := jobs.claim(t.Context(), ticket.ID)
		if claim == nil {
			t.Fatal("missing claim")
		}
		jobs.complete(t.Context(), claim, json.RawMessage("{}"), "")
		clear(claim.image)
	}

	// 満杯でも同一の入力なら同じ ID を返す。内容の相違を容量エラーで隠さない。
	now = now.Add(1250 * time.Millisecond)
	expectLimit(t, jobs, 9999, "TICKETS", "899")
	replay := submit(t, jobs, 1, "one")
	view, failure := jobs.get(1, first.ID, false)
	if replay.ID != first.ID || failure.Code != "" || string(view.Result) != "{}" ||
		jobs.usedBytes != 2*maxTickets || len(jobs.active) != 0 || jobs.jobs[first.ID].image != nil {
		t.Fatal("retained result or reservation changed")
	}
	if _, failure := jobs.enqueue(1, "one", "changed", "ja", "image/png", nil); failure.Code != "IDEMPOTENCY_CONFLICT" {
		t.Fatal("lost conflict during saturation")
	}

	// 期限ちょうどの受付は清掃タイマーを待たず全予算を再利用できる。
	now = first.Expires
	next := submit(t, jobs, 1, "one")
	if next.ID == first.ID || jobs.usedBytes != MaxResult || len(jobs.replays) != 1 || len(jobs.recent) != 1 {
		t.Fatal("expired budget or replay survived")
	}
}

// TestResultByteBudget は小さな結果が複数失効して初めて最大応答分を予約できる境界を確認する。
func TestResultByteBudget(t *testing.T) {
	// 大容量の割当を避け、同じ読み取り専用バッファを複数の保管結果に使う。
	jobs := NewMemoryStore()
	now := time.Now()
	jobs.now = func() time.Time { return now }
	payload := make(json.RawMessage, MaxResult)
	var first Accepted
	for i := 0; i < maxStorage/MaxResult; i++ {
		ticket := submit(t, jobs, int64(i+1), "one")
		size := MaxResult
		if i < 2 {
			size = MaxResult / 2
		}
		if i == 0 {
			first = ticket
			now = now.Add(10 * time.Second)
		}
		jobs.finish(jobs.jobs[ticket.ID], "SUCCEEDED", payload[:size], "")
	}

	// 残り 1 件の予約中は締切で再判定する。最大サイズで完了すると保管期限まで待つ。
	last := submit(t, jobs, 500, "last")
	expectLimit(t, jobs, 501, "RESULT_BYTES", "20")
	claim := jobs.claim(t.Context(), last.ID)
	jobs.complete(t.Context(), claim, payload, "")
	expectLimit(t, jobs, 501, "RESULT_BYTES", "900")

	// 最初の半分だけでは不足する。二重取消でも過剰に枠を返さない。
	now = first.Expires
	expectLimit(t, jobs, 501, "RESULT_BYTES", "10")
	for range 2 {
		jobs.get(500, last.ID, true)
	}
	ticket := submit(t, jobs, 501, "blocked")
	if jobs.usedBytes != maxStorage-MaxResult/2 {
		t.Fatalf("unexpected budget %d", jobs.usedBytes)
	}

	// 交換可能なモデルが上限を超えた応答を返しても保存しない。
	jobs.complete(t.Context(), jobs.claim(t.Context(), ticket.ID), make(json.RawMessage, MaxResult+1), "")
	if view, _ := jobs.get(501, ticket.ID, false); view.Status != "FAILED" || view.Result != nil {
		t.Fatal("oversized result was retained")
	}
}

// TestActiveAndMinute は取消後の待機列、所有者制限、実行期限の優先順位を確認する。
func TestActiveAndMinute(t *testing.T) {
	jobs := NewMemoryStore()
	now := time.Now()
	jobs.now = func() time.Time { return now }

	// 多数の取消通知が残っても次の有効な作業を引き受けられる。
	for i := int64(1); i <= 40; i++ {
		ticket := submit(t, jobs, i, "cancel")
		jobs.get(i, ticket.ID, true)
	}
	for i := range 8 {
		ticket := submit(t, jobs, 100, strconv.Itoa(i))
		jobs.get(100, ticket.ID, true)
	}
	first := submit(t, jobs, 100, "a")
	submit(t, jobs, 100, "b")
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if id, ok := jobs.next(ctx); !ok || id != first.ID {
		t.Fatal("stale dispatch")
	}

	// 一分枠は二件の実行枠より遅く戻る。他の所有者には全体枠が適用される。
	expectLimit(t, jobs, 100, "OWNER_MINUTE", "60")
	for i := int64(0); i < maxActive-2; i++ {
		submit(t, jobs, 200+i, "one")
	}
	now = now.Add(1100 * time.Millisecond)
	expectLimit(t, jobs, 300, "ACTIVE", "19")
	now = now.Add(19 * time.Second)
	submit(t, jobs, 300, "blocked")
	expectLimit(t, jobs, 100, "OWNER_MINUTE", "40")
	now = now.Add(40 * time.Second)
	submit(t, jobs, 100, "blocked")
}

// BenchmarkOCRAdmission は保管件数だけを変え、同じ新規所有者の受付判定コストを比較する。
// 画像処理やネットワークを含めず、ロック取得と上限判定の時間と割当量を測る。
func BenchmarkOCRAdmission(b *testing.B) {
	for _, retained := range []int{0, 256, maxTickets - 1} {
		b.Run(strconv.Itoa(retained), func(b *testing.B) {
			// 非同期の清掃を動かさず、完了結果の件数を計測中は固定する。
			jobs := NewMemoryStore()
			now := time.Now()
			jobs.now = func() time.Time { return now }
			for i := range retained {
				ticket, err := jobs.enqueue(int64(i+1), "one", "image", "ja", "image/png", []byte("crop"))
				if err.Code != "" {
					b.Fatal(err)
				}
				jobs.finish(jobs.jobs[ticket.ID], "SUCCEEDED", json.RawMessage("{}"), "")
			}

			// 本番と同じ順で期限を処理し、受付可能なケースのみ繰り返す。
			b.ReportAllocs()
			for b.Loop() {
				jobs.mu.Lock()
				jobs.pruneLocked(now, false)
				failure := jobs.admission(9999, now)
				jobs.mu.Unlock()
				if failure.Code != "" {
					b.Fatal(failure)
				}
			}
		})
	}
}

// TestOtherRetryWindows は処理枠を早期返却でき、翻訳の固定窓は残り時間を返すことを確認する。
func TestOtherRetryWindows(t *testing.T) {
	now := time.Now()
	uploads := slots{until: make([]time.Time, 1)}
	release, _ := uploads.reserve(now, UploadTimeout, "UPLOAD")
	if _, p := uploads.reserve(now.Add(1500*time.Millisecond), UploadTimeout, "UPLOAD"); p.RetryAfter != "14" {
		t.Fatal(p)
	}
	release()
	if done, p := uploads.reserve(now, UploadTimeout, "UPLOAD"); p.Code != "" {
		t.Fatal(p)
	} else {
		done()
	}

	// 利用者別の枠は呼び出し終了だけでは戻さない。
	s := &Service{windows: make(map[int64]window)}
	for range 70 {
		if p := s.reserveTranslation(101, now); p.Code != "" {
			t.Fatal(p)
		}
	}
	if p := s.reserveTranslation(101, now.Add(9*time.Second)); p.RetryAfter != "51" || p.Reason != "TRANSLATION_MINUTE" {
		t.Fatal(p)
	}
}
