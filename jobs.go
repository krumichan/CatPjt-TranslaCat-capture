package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sync"
	"time"
)

const (
	retention      = 15 * time.Minute
	jobDeadline    = 20 * time.Second
	ocrCallTimeout = 8 * time.Second
)

type accepted struct {
	ID      string    `json:"jobId"`
	Status  string    `json:"status"`
	Expires time.Time `json:"expiresAt"`
}

type jobView struct {
	accepted
	Result    json.RawMessage `json:"result"`
	ErrorCode *string         `json:"errorCode"`
}

type replayKey struct {
	owner int64
	key   string
}

type job struct {
	view        jobView
	key         replayKey
	fingerprint [32]byte
	imageID     string
	language    string
	mediaType   string
	image       []byte
	deadline    time.Time
	cancel      context.CancelFunc
}

type window struct {
	expires time.Time
	count   int
}

// jobRepository は短命な入力・状態と、同じ受付を二重実行しない所有権を扱う。
type jobRepository interface {
	enqueue(int64, string, string, string, string, []byte) (accepted, problem)
	get(int64, string, bool) (jobView, problem)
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
	mu      sync.Mutex
	jobs    map[string]*job
	replays map[replayKey]*job
	queue   chan string
}

// model はOCRと翻訳の外部委譲境界。作業の取得と一時保存には関与しない。
type model interface {
	recognize(context.Context, string, string, string, []byte) (json.RawMessage, string)
	translate(context.Context, translation) (translations, problem)
}

type service struct {
	ai         model
	repository jobRepository
	mu         sync.Mutex
	uploads    chan struct{}
	translates chan struct{}
	windows    map[int64]window
}

// newMemoryJobs はプロセス内で完結する短期作業リポジトリを作る。
func newMemoryJobs() *memoryJobs {
	return &memoryJobs{jobs: make(map[string]*job), replays: make(map[replayKey]*job), queue: make(chan string, 32)}
}

// newService は画像の保存領域と同時実行数を制限した作業キューを開始する。
func newService(ctx context.Context, ai model, repository jobRepository) *service {
	s := &service{
		ai: ai, repository: repository, uploads: make(chan struct{}, 4),
		translates: make(chan struct{}, 8), windows: make(map[int64]window),
	}
	for i := 0; i < 2; i++ {
		go s.worker(ctx)
	}
	go s.janitor(ctx)
	return s
}

// enqueue はアカウントとキーの範囲で同じ画像の受付を再現する。
func (s *memoryJobs) enqueue(owner int64, key, imageID, language, mediaType string, image []byte) (accepted, problem) {
	hash := sha256.New()
	_, _ = hash.Write([]byte(imageID + ":" + language + ":" + mediaType + ":"))
	_, _ = hash.Write(image)
	fingerprint := [32]byte(hash.Sum(nil))
	now := time.Now().UTC()

	// 同じキーの判定と受付を同じロックに入れ、同時再送を二重登録しない。
	s.mu.Lock()
	defer s.mu.Unlock()
	if prior := s.replays[replayKey{owner, key}]; prior != nil && now.Before(prior.view.Expires) {
		if prior.fingerprint != fingerprint {
			return accepted{}, problem{409, "IDEMPOTENCY_CONFLICT", ""}
		}
		return prior.view.accepted, problem{}
	}

	// 完了済みの結果もメモリ上限に含め、アカウント別の作業数と受付数を制限する。
	active, recent, total := 0, 0, 0
	for _, j := range s.jobs {
		running := now.Before(j.deadline) && (j.view.Status == "QUEUED" || j.view.Status == "RUNNING")
		if running {
			total++
		}
		if j.key.owner == owner {
			if running {
				active++
			}
			if j.deadline.Add(time.Minute - jobDeadline).After(now) {
				recent++
			}
		}
	}
	if active >= 2 || recent >= 10 || total >= 16 || len(s.jobs) >= 256 {
		return accepted{}, problem{429, "RATE_LIMITED", "5"}
	}
	id, err := newID()
	if err != nil {
		return accepted{}, unavailable
	}
	jobKey := replayKey{owner, key}
	j := &job{
		view: jobView{accepted: accepted{id, "QUEUED", now.Add(retention)}},
		key:  jobKey, fingerprint: fingerprint, imageID: imageID, language: language,
		mediaType: mediaType, image: image, deadline: now.Add(jobDeadline),
	}
	select {
	case s.queue <- id:
		s.jobs[id] = j
		s.replays[jobKey] = j
		return j.view.accepted, problem{}
	default:
		return accepted{}, problem{429, "RATE_LIMITED", "5"}
	}
}

// get は所有者だけに未失効の現状を返す。取消は遅いモデル応答を無効にする。
func (s *memoryJobs) get(owner int64, id string, cancel bool) (jobView, problem) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[id]
	now := time.Now()
	if j == nil || j.key.owner != owner || !now.Before(j.view.Expires) {
		return jobView{}, missing
	}
	if cancel {
		s.finish(j, "CANCELED", nil, "")
	} else if !now.Before(j.deadline) && (j.view.Status == "QUEUED" || j.view.Status == "RUNNING") {
		s.finish(j, "FAILED", nil, "OCR_DEADLINE_EXCEEDED")
	}
	return j.view, problem{}
}

// worker は受付時点の締切を作業に引き継ぎ、同時に二件までOCRを実行する。
func (s *service) worker(ctx context.Context) {
	for {
		id, ok := s.repository.next(ctx)
		if !ok {
			return
		}
		s.process(ctx, id)
	}
}

// next は所有リポジトリの通知を受け、停止中は新しい通知を待たない。
func (s *memoryJobs) next(ctx context.Context) (string, bool) {
	select {
	case <-ctx.Done():
		return "", false
	case id := <-s.queue:
		return id, true
	}
}

// process はロックの外でAIを呼び、取り消されていない作業だけに結果を設定する。
func (s *service) process(parent context.Context, id string) {
	claim := s.repository.claim(parent, id)
	if claim == nil {
		return
	}
	defer claim.cancel()
	defer clear(claim.image)

	// 不正画像以外の一時障害は残り時間内で一度だけ再試行する。
	result, failure := s.ai.recognize(claim.ctx, claim.imageID, claim.language, claim.mediaType, claim.image)
	if failure != "" && failure != "OCR_DECODE_FAILED" && time.Until(claim.deadline) > time.Second && claim.ctx.Err() == nil {
		result, failure = s.ai.recognize(claim.ctx, claim.imageID, claim.language, claim.mediaType, claim.image)
	}
	s.repository.complete(parent, claim, result, failure)
}

// claim は作業の所有権を取得し、画像参照を実行中のワーカーへ移す。
func (s *memoryJobs) claim(parent context.Context, id string) *jobClaim {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[id]
	if j == nil || j.view.Status != "QUEUED" || !time.Now().Before(j.deadline) || parent.Err() != nil {
		return nil
	}
	ctx, cancel := context.WithDeadline(parent, j.deadline)
	j.cancel = cancel
	j.view.Status = "RUNNING"
	claim := &jobClaim{id: id, lease: id, ctx: ctx, cancel: cancel, imageID: j.imageID, language: j.language,
		mediaType: j.mediaType, image: j.image, deadline: j.deadline}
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
	if !time.Now().Before(j.deadline) {
		failure = "OCR_DEADLINE_EXCEEDED"
	}
	if failure == "" {
		s.finish(j, "SUCCEEDED", result, "")
	} else {
		s.finish(j, "FAILED", nil, failure)
	}
}

// finish はロック内で作業を終わらせ、残っている画像と取消ハンドルを解放する。
func (s *memoryJobs) finish(j *job, status string, result json.RawMessage, code string) {
	clear(j.image)
	j.image = nil
	if j.cancel != nil {
		j.cancel()
		j.cancel = nil
	}
	j.view.Status, j.view.Result, j.view.ErrorCode = status, result, nil
	if code != "" {
		j.view.ErrorCode = &code
	}
}

// janitor は受付レコードと画像・結果を締切とTTLに従って破棄する。
func (s *service) janitor(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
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

// prune は作業とその再送キーを同時に削除する。
func (s *memoryJobs) prune(now time.Time, stopping bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, j := range s.jobs {
		if stopping || !now.Before(j.view.Expires) {
			s.finish(j, "CANCELED", nil, "")
			if s.replays[j.key] == j {
				delete(s.replays, j.key)
			}
			delete(s.jobs, id)
		} else if !now.Before(j.deadline) && (j.view.Status == "QUEUED" || j.view.Status == "RUNNING") {
			s.finish(j, "FAILED", nil, "OCR_DEADLINE_EXCEEDED")
		}
	}
}

// newID は保存と公開に使用する正準UUIDを生成する。
func newID() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}
	bytes[6] = (bytes[6] & 15) | 64
	bytes[8] = (bytes[8] & 63) | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", bytes[:4], bytes[4:6], bytes[6:8], bytes[8:10], bytes[10:]), nil
}
