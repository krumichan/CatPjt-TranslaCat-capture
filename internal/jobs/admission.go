package jobs

import (
	"strconv"
	"sync"
	"time"
)

// UploadTimeout は本文読取と処理枠の再判定で共有する上限。
const UploadTimeout = 15 * time.Second

// MaxResult は上流の読取制限と結果の予約に共通のバイト数。
const MaxResult = 1 << 20

const (
	maxActive  = 16
	maxTickets = 4096
	maxStorage = 256 << 20
)

type slots struct {
	mu    sync.Mutex
	until []time.Time
}

// reserve は返却関数を一度だけ呼ぶ条件で処理枠を貸す。満杯なら最初の締切を案内する。
// 期限は再試行の目安であり、実処理が終了するまでは枠を再利用しない。
func (s *slots) reserve(now time.Time, timeout time.Duration, reason string) (func(), Failure) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 待機列は作らず、空きが見つかった時点でその枠だけを予約する。
	var first time.Time
	for i, until := range s.until {
		if until.IsZero() {
			s.until[i] = now.Add(timeout)
			return func() {
				s.mu.Lock()
				s.until[i] = time.Time{}
				s.mu.Unlock()
			}, Failure{}
		}
		if first.IsZero() || until.Before(first) {
			first = until
		}
	}
	return nil, limited(reason, first.Sub(now))
}

// expiry は公開日時の UTC 変換前と同じ単調時計で保管期限を比較する。
func (j *job) expiry() time.Time {
	return j.deadline.Add(retention - jobDeadline)
}

// pruneLocked は固定 TTL の受付順を利用し、先頭の失効分だけを取り除く。
// 停止時には再送キーと所有者別の受付記録もすべて解放する。
func (s *memoryJobs) pruneLocked(now time.Time, stopping bool) {
	// 実行期限切れは画像と予約を先に返し、失敗状態を照会できるようにする。
	for len(s.active) > 0 && !now.Before(s.active[0].deadline) {
		s.finish(s.active[0], "FAILED", nil, "OCR_DEADLINE_EXCEEDED")
	}

	// 参照を配列にも残さない。直近一分間の記録は所有者の最終受付から一分後には不要。
	for len(s.history) > 0 {
		j := s.history[0]
		if !stopping && now.Before(j.expiry()) {
			break
		}
		s.history[0] = nil
		s.history = s.history[1:]
		s.finish(j, "CANCELED", nil, "")
		delete(s.jobs, j.view.ID)
		delete(s.replays, j.key)
		times := s.recent[j.key.owner]
		if stopping || len(times) == 0 || !now.Before(times[len(times)-1]) {
			delete(s.recent, j.key.owner)
		}
	}
}

// admission はロック内で新規受付の全条件を調べ、最後に解消する制限を秒単位で返す。
// 実行中の予約は結果確定で変わり得るため、締切を次の再判定時刻とする。
func (s *memoryJobs) admission(owner int64, now time.Time) Failure {
	var reason string
	var retryAt time.Time
	// 同時に複数の制限に達した場合、短い方の期限だけで再試行させない。
	wait := func(code string, until time.Time) {
		if until.After(retryAt) {
			retryAt, reason = until, code
		}
	}

	// 終了や取消でも直近一分の受付数は戻さない。拒否された新規所有者は登録しない。
	times := s.recent[owner]
	for len(times) > 0 && !now.Before(times[0]) {
		times = times[1:]
	}
	if len(times) == 0 {
		delete(s.recent, owner)
	} else {
		s.recent[owner] = times
	}
	if len(times) >= 10 {
		wait("OWNER_MINUTE", times[0])
	}

	// 実行中と待機中だけが同時処理枠を使う。受付順で最初の締切を採用する。
	var first *job
	for _, j := range s.active {
		if j.key.owner == owner {
			if first != nil {
				wait("OWNER_ACTIVE", first.deadline)
				break
			}
			first = j
		}
	}
	if len(s.active) >= maxActive {
		wait("ACTIVE", s.active[0].deadline)
	}
	if len(s.history) >= maxTickets {
		wait("TICKETS", s.history[0].expiry())
	}

	// 最大応答を保証できないときだけ、必要量を解放する最初の保管期限を探す。
	if needed := s.usedBytes + MaxResult - maxStorage; needed > 0 {
		var release time.Time
		if len(s.active) > 0 {
			release = s.active[0].deadline
		}
		for _, j := range s.history {
			if !release.IsZero() && !j.expiry().Before(release) {
				break
			}
			needed -= len(j.view.Result)
			if needed <= 0 {
				release = j.expiry()
				break
			}
		}
		wait("RESULT_BYTES", release)
	}
	if reason == "" {
		return Failure{}
	}
	return limited(reason, retryAt.Sub(now))
}

// limited は既存のエラー本文を保ち、再判定までの端数を切り上げて HTTP ヘッダーへ渡す。
func limited(reason string, delay time.Duration) Failure {
	seconds := max(1, int((delay+time.Second-1)/time.Second))
	return Failure{Code: "RATE_LIMITED", RetryAfter: strconv.Itoa(seconds), Reason: reason}
}
