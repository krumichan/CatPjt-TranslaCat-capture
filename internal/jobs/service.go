package jobs

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"
)

const (
	retention   = 15 * time.Minute
	jobDeadline = 20 * time.Second
)

type replayKey struct {
	owner int64
	key   string
}

type job struct {
	view        View
	key         replayKey
	fingerprint [32]byte
	imageID     string
	language    string
	mediaType   string
	image       []byte
	deadline    time.Time
	cancel      context.CancelFunc
	dispatched  bool
}

type window struct {
	expires time.Time
	count   int
}

// jobRepository は短命な入力・状態と、同じ受付を二重実行しない所有権を扱う。
type jobRepository interface {
	enqueue(int64, string, string, string, string, []byte) (Accepted, Failure)
	get(int64, string, bool) (View, Failure)
	next(context.Context) (string, bool)
	claim(context.Context, string) *jobClaim
	complete(context.Context, *jobClaim, json.RawMessage, string)
	prune(time.Time, bool)
}

type jobClaim struct {
	id        string
	lease     string
	ctx       context.Context
	cancel    context.CancelFunc
	imageID   string
	language  string
	mediaType string
	image     []byte
	deadline  time.Time
}

type memoryJobs struct {
	mu        sync.Mutex
	jobs      map[string]*job
	replays   map[replayKey]*job
	history   []*job
	active    []*job
	recent    map[int64][]time.Time
	usedBytes int
	wake      chan struct{}
	now       func() time.Time
}

// Recognizer は受付済みの画像だけを期限内に認識する。
type Recognizer interface {
	Recognize(context.Context, string, string, string, []byte) (json.RawMessage, string)
}

// Translator は画像の受付状態に依存せず、選択されたテキストを翻訳する。
type Translator interface {
	Translate(context.Context, Translation) (Translations, Failure)
}

// Model は両機能を一つの接続先で提供する既存のアダプター契約を保つ。
type Model interface {
	Recognizer
	Translator
}

// Service は認識ジョブと翻訳を所有者スコープ・容量制限で管理する。
type Service struct {
	recognizer Recognizer
	translator Translator
	repository jobRepository
	mu         sync.Mutex
	uploads    slots
	translates slots
	windows    map[int64]window
}

// NewMemoryStore は期限付き画像をプロセス内だけで保管するリポジトリを作る。
func NewMemoryStore() *memoryJobs {
	return &memoryJobs{
		jobs:    make(map[string]*job),
		replays: make(map[replayKey]*job),
		recent:  make(map[int64][]time.Time),
		wake:    make(chan struct{}, 1),
		now:     time.Now,
	}
}

// NewService は注入された AI とリポジトリを使い、OCR ワーカーと定期破棄処理を開始する。
// ctx はバックグラウンド処理の寿命を表す。アップロード枠と翻訳枠はサービス内で別に管理する。
func NewService(ctx context.Context, ai Model, repository jobRepository) *Service {
	return NewServiceWithModels(ctx, ai, ai, repository)
}

// NewServiceWithModels は nil の機能への新規要求を拒否し、所有者の照会・取消と定期破棄を維持する。
func NewServiceWithModels(ctx context.Context, recognizer Recognizer, translator Translator, repository jobRepository) *Service {
	// 画像受付と翻訳リクエストの枠を分け、片方の集中で同じ枠を使い切らないようにする。
	s := &Service{
		recognizer: recognizer,
		translator: translator,
		repository: repository,
		uploads:    slots{until: make([]time.Time, 4)},
		translates: slots{until: make([]time.Time, 8)},
		windows:    make(map[int64]window),
	}

	// OCR が無効なら待機中の画像に触れない。期限による削除は両機能が無効でも続ける。
	if recognizer != nil {
		for i := 0; i < 2; i++ {
			go s.worker(ctx)
		}
	}
	go s.janitor(ctx)
	return s
}

// enqueue は所有者の再送キーと画像の指紋から、既存の受付または新しい待機ジョブを返す。
// 同じキーで画像・言語が異なる場合は 409、容量を超える場合は 429 を返す。
// 成功した新規受付では、画像をワーカーが使用するまでリポジトリが保持する。
func (s *memoryJobs) enqueue(owner int64, key, imageID, language, mediaType string, image []byte) (Accepted, Failure) {
	// 指紋の計算はロック外で済ませ、他の所有者の処理を画像サイズに比例して待たせない。
	hash := sha256.New()
	_, _ = hash.Write([]byte(imageID + ":" + language + ":" + mediaType + ":"))
	_, _ = hash.Write(image)
	fingerprint := [32]byte(hash.Sum(nil))

	// 同じキーの判定と受付を同じロックに入れ、同時再送を二重登録しない。
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.pruneLocked(now, false)
	if prior := s.replays[replayKey{owner, key}]; prior != nil {
		if prior.fingerprint != fingerprint {
			return Accepted{}, Failure{Code: "IDEMPOTENCY_CONFLICT"}
		}
		return prior.view.Accepted, Failure{}
	}

	// 再送には新たな予算を使わない。新規受付だけが実行枠・結果予約・履歴枠を必要とする。
	if failure := s.admission(owner, now); failure.Code != "" {
		return Accepted{}, failure
	}

	// 受付枠があると分かった後で公開 ID を採番し、保存期限と実行期限を同じ時点から求める。
	id, err := newID()
	if err != nil {
		return Accepted{}, Failure{Code: "TEMPORARILY_UNAVAILABLE"}
	}
	jobKey := replayKey{owner, key}
	j := &job{
		view:        View{Accepted: Accepted{id, "QUEUED", now.Add(retention).UTC()}},
		key:         jobKey,
		fingerprint: fingerprint,
		imageID:     imageID,
		language:    language,
		mediaType:   mediaType,
		image:       image,
		deadline:    now.Add(jobDeadline),
	}

	// 最大応答分を予約してから公開する。取消済みの ID が通知用チャネルを占有することはない。
	s.jobs[id] = j
	s.replays[jobKey] = j
	s.history = append(s.history, j)
	s.active = append(s.active, j)
	s.recent[owner] = append(s.recent[owner], now.Add(time.Minute))
	s.usedBytes += MaxResult
	s.notify()
	return j.view.Accepted, Failure{}
}

// get は同じ所有者の有効なジョブを返し、cancel が true の場合は取消を確定する。
// 他人のジョブ、期限切れ、未登録はいずれも missing を返し、別の所有者に存在を公開しない。
func (s *memoryJobs) get(owner int64, id string, cancel bool) (View, Failure) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[id]
	now := s.now()
	if j == nil || j.key.owner != owner || !now.Before(j.expiry()) {
		return View{}, Failure{Code: "NOT_FOUND"}
	}

	// 照会時も実行期限を適用する。取消と遅い結果の確定は同じロックで競合を解決する。
	if cancel {
		s.finish(j, "CANCELED", nil, "")
	} else if !now.Before(j.deadline) && (j.view.Status == "QUEUED" || j.view.Status == "RUNNING") {
		s.finish(j, "FAILED", nil, "OCR_DEADLINE_EXCEEDED")
	}
	return j.view, Failure{}
}

// worker は受付時点の締切を作業に引き継ぎ、同時に二件までOCRを実行する。
func (s *Service) worker(ctx context.Context) {
	for {
		id, ok := s.repository.next(ctx)
		if !ok {
			return
		}
		s.process(ctx, id)
	}
}

// notify は作業の有無だけを通知する。複数の受付を一つにまとめても順序は active に残る。
func (s *memoryJobs) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// next は受付順に一度だけ ID を渡す。通知後の取消は claim でも再確認する。
func (s *memoryJobs) next(ctx context.Context) (string, bool) {
	for ctx.Err() == nil {
		// 取り出しと次の待機者への通知を同じロック内で行う。
		s.mu.Lock()
		for _, j := range s.active {
			if j.view.Status == "QUEUED" && !j.dispatched {
				j.dispatched = true
				s.notify()
				s.mu.Unlock()
				return j.view.ID, true
			}
		}
		s.mu.Unlock()

		// 既に取消済みの通知だけを受けた場合も、停止を妨げず再確認する。
		select {
		case <-ctx.Done():
			return "", false
		case <-s.wake:
		}
	}
	return "", false
}

// process は実行権を取得できたジョブだけを AI に送り、結果をリポジトリに渡す。
// 取り出し済みの画像はこのワーカーが消去し、結果を採用するかは complete が改めて確認する。
func (s *Service) process(parent context.Context, id string) {
	claim := s.repository.claim(parent, id)
	if claim == nil {
		return
	}

	// 実行を引き受けた側でキャンセル資源と画像バッファの解放を予約する。
	defer claim.cancel()
	defer clear(claim.image)

	// 不正画像以外の一時障害は残り時間内で一度だけ再試行する。
	result, failure := s.recognizer.Recognize(claim.ctx, claim.imageID, claim.language, claim.mediaType, claim.image)
	if failure != "" && failure != "OCR_DECODE_FAILED" &&
		time.Until(claim.deadline) > time.Second && claim.ctx.Err() == nil {
		result, failure = s.recognizer.Recognize(claim.ctx, claim.imageID, claim.language, claim.mediaType, claim.image)
	}

	// 外部呼び出しの間に取り消された可能性があるため、完了判定はリポジトリ側で行う。
	s.repository.complete(parent, claim, result, failure)
}

// claim は待機中かつ期限内のジョブを実行中にし、画像の所有権をワーカーへ移す。
// 停止中、取消済み、実行済みなど引き受けられない作業では nil を返す。
func (s *memoryJobs) claim(parent context.Context, id string) *jobClaim {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[id]
	if j == nil ||
		j.view.Status != "QUEUED" ||
		!s.now().Before(j.deadline) ||
		parent.Err() != nil {
		return nil
	}

	// 受付時に決まった期限を引き継ぎ、新しい実行開始時点から時間を延長しない。
	ctx, cancel := context.WithDeadline(parent, j.deadline)
	j.cancel = cancel
	j.view.Status = "RUNNING"
	claim := &jobClaim{id: id, lease: id, ctx: ctx, cancel: cancel, imageID: j.imageID, language: j.language,
		mediaType: j.mediaType, image: j.image, deadline: j.deadline}

	// ワーカーが処理中の画像は、リポジトリの破棄処理から参照できないようにする。
	j.image = nil
	return claim
}

// complete は現在の実行だけを確定し、取消や失効後の遅延応答を無視する。
func (s *memoryJobs) complete(parent context.Context, claim *jobClaim, result json.RawMessage, failure string) {
	// 取消・失効後に届いた結果で状態を上書きしない。
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[claim.id]
	if j == nil || claim.lease != j.view.ID || j.view.Status != "RUNNING" || parent.Err() != nil {
		return
	}

	// 成功した AI 応答でも、受付期限に間に合わなかった結果は公開しない。
	if !s.now().Before(j.deadline) {
		failure = "OCR_DEADLINE_EXCEEDED"
	} else if len(result) > MaxResult {
		failure = "OCR_UNAVAILABLE"
	}
	if failure == "" {
		// 上流の余分なバッファ容量を保持せず、実際に保管する長さだけを計上する。
		saved := make(json.RawMessage, len(result))
		copy(saved, result)
		s.finish(j, "SUCCEEDED", saved, "")
	} else {
		s.finish(j, "FAILED", nil, failure)
	}
}

// finish はロック内で作業を終わらせ、残っている画像と取消ハンドルを解放する。
func (s *memoryJobs) finish(j *job, status string, result json.RawMessage, code string) {
	// 終了済みの取消では実データ分だけを返し、重複取消で予約を二重に返さない。
	if i := slices.Index(s.active, j); i >= 0 {
		s.active = slices.Delete(s.active, i, i+1)
		s.usedBytes -= MaxResult
	} else {
		s.usedBytes -= len(j.view.Result)
	}
	s.usedBytes += len(result)

	// 参照を失う前に画像を消去し、実行中の処理へ終了を伝える。待機中は取消ハンドルがない。
	clear(j.image)
	j.image = nil
	if j.cancel != nil {
		j.cancel()
		j.cancel = nil
	}

	// 新しい状態をまとめて設定し、以前の失敗コードを成功結果や取消へ引き継がない。
	j.view.Status, j.view.Result, j.view.ErrorCode = status, result, nil
	if code != "" {
		j.view.ErrorCode = &code
	}
}

// janitor は通常時に締切と保持期限を見直し、ctx が終わると全ジョブの破棄を行って戻る。
func (s *Service) janitor(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	// 通常の期限処理と停止時の最終破棄を一つのループで扱う。
	for {
		select {
		case now := <-ticker.C:
			s.repository.prune(now, false)
		case <-ctx.Done():
			s.repository.prune(time.Now(), true)
			return
		}
	}
}

// prune は停止時に全ジョブを破棄し、運転中は失効済みの受付と結果を削除する。
// 実行期限だけが切れたジョブは、照会できる失敗状態として保持期間まで残す。
func (s *memoryJobs) prune(now time.Time, stopping bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(now, stopping)
}

// newID は保存と公開に使用する正準UUIDを生成する。
func newID() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}

	// UUID v4 が要求するバージョンとバリアントだけを上書きして返す。
	bytes[6] = (bytes[6] & 15) | 64
	bytes[8] = (bytes[8] & 63) | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", bytes[:4], bytes[4:6], bytes[6:8], bytes[8:10], bytes[10:]), nil
}

// ReserveUpload は本文読み込み前に処理枠を確保する。成功時は返された関数で必ず解放する。
func (s *Service) ReserveUpload() (func(), Failure) {
	if s.recognizer == nil {
		return nil, Failure{Code: "TEMPORARILY_UNAVAILABLE"}
	}
	return s.uploads.reserve(time.Now(), UploadTimeout, "UPLOAD")
}

// Enqueue は認証済み所有者に作業を登録する。同じ再送キーは同じ受付結果を返す。
func (s *Service) Enqueue(owner int64, key, imageID, language, mediaType string, image []byte) (Accepted, Failure) {
	// HTTP を経由しない呼び出しでも、処理できない画像や再送キーを保存しない。
	if s.recognizer == nil {
		return Accepted{}, Failure{Code: "TEMPORARILY_UNAVAILABLE"}
	}
	return s.repository.enqueue(owner, key, imageID, language, mediaType, image)
}

// Inspect は本人の現在状態を返し、cancel の場合は同じロックで中止する。
func (s *Service) Inspect(owner int64, id string, cancel bool) (View, Failure) {
	return s.repository.get(owner, id, cancel)
}

// Translate は所有者とプロセスの予算を取得後、取消を上流の一回の呼び出しへ伝える。
func (s *Service) Translate(ctx context.Context, owner int64, input Translation) (Translations, Failure) {
	// 無効な機能には所有者予算も実行枠も割り当てない。
	if s.translator == nil {
		return Translations{}, Failure{Code: "TEMPORARILY_UNAVAILABLE"}
	}

	// 同時実行枠を確保できた呼び出しだけが所有者予算を消費する。
	release, limit := s.translates.reserve(time.Now(), input.Timeout(), "TRANSLATION")
	if limit.Code != "" {
		return Translations{}, limit
	}
	defer release()
	if failure := s.reserveTranslation(owner, time.Now()); failure.Code != "" {
		return Translations{}, failure
	}

	return s.translator.Translate(ctx, input)
}

// reserveTranslation は owner の一分間の翻訳枠を一件消費する。
// 同じ枠の 70 件目を超えるか、新しい所有者を登録できない場合は再試行時刻を返す。
func (s *Service) reserveTranslation(owner int64, now time.Time) Failure {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 使用中の所有者を追い出さず、上限に達した時点で期限切れの枠だけを回収する。
	var first time.Time
	if len(s.windows) >= 10000 {
		for id, limit := range s.windows {
			if !now.Before(limit.expires) {
				delete(s.windows, id)
			} else if first.IsZero() || limit.expires.Before(first) {
				first = limit.expires
			}
		}
	}

	// 既存の所有者は現在の枠を引き継ぐ。新規の所有者だけに枠数の上限を適用する。
	current, exists := s.windows[owner]
	if !exists && len(s.windows) >= 10000 {
		return limited("TRANSLATION_OWNERS", first.Sub(now))
	}

	// 個別の期限を先に更新し、同じロック内で上限判定と消費を行う。
	if !now.Before(current.expires) {
		current = window{expires: now.Add(time.Minute)}
	}
	if current.count >= 70 {
		return limited("TRANSLATION_MINUTE", current.expires.Sub(now))
	}
	current.count++
	s.windows[owner] = current
	return Failure{}
}
