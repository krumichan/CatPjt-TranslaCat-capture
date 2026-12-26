package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/KrumiChan/CatPjt-TranslaCat-capture/internal/jobs"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
)

const api = "/api/v1/image-translation"

var uuidPattern = regexp.MustCompile("(?i)^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")

const maxImage = 8 << 20

var segmentID = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}$")

type handlers struct{ jobs *jobs.Service }

// Routes は公開 REST パスを維持し、認証した所有者と業務サービスを接続する。
func Routes(svc *jobs.Service, auth VerifySession) http.Handler {
	return RoutesForReplica(svc, auth, Replica{})
}

// RoutesForReplica は認証後に OCR の担当を検査し、翻訳は分割対象から外す。
func RoutesForReplica(svc *jobs.Service, auth VerifySession, partition Replica) http.Handler {
	s := handlers{jobs: svc}
	// ルートの正規化とパニック時の公開エラー形式を、各ルートを追加する前に決める。
	router := gin.New()
	router.RedirectTrailingSlash = false
	router.HandleMethodNotAllowed = true
	_ = router.SetTrustedProxies(nil)
	router.Use(gin.CustomRecoveryWithWriter(io.Discard, func(c *gin.Context, _ any) {
		c.Abort()
		fail(c, unavailable)
	}))

	// 稼働確認はモデルやセッションに接続しない。保護が必要な操作だけを同じ認証グループへ登録する。
	router.GET("/healthz", func(c *gin.Context) { respond(c, 204, nil) })
	group := router.Group(api, requireSession(auth))
	ocr := group.Group("/ocr-jobs", partition.requireReplica)
	ocr.POST("", s.create)
	ocr.GET("/:id", s.read)
	ocr.DELETE("/:id", s.read)
	group.POST("/translations", s.translate)
	return router
}

// requireSession は検証済みのアカウントIDだけをハンドラへ渡す。
func requireSession(auth VerifySession) gin.HandlerFunc {
	return func(c *gin.Context) {
		// セッション照合が失敗した時点で連鎖を止め、所有者が未確定の要求を OCR や保存へ進めない。
		owner, failure := auth(c.Request)
		if failure.Code != "" {
			c.Abort()
			fail(c, failure)
			return
		}

		// 保護された後続処理に渡す所有者を、照合済みの ID で固定する。
		c.Set("owner", owner)
		c.Next()
	}
}

// create は認証済みの所有者に対する OCR ジョブを受け付ける。
// Idempotency-Key と画像を検証し、保存できたジョブには 202 と取得先を返す。
// 同時アップロード枠が埋まっている場合は本文を読み込む前に 429 を返す。
func (s handlers) create(c *gin.Context) {
	// 再送キーを先に確認し、不正な要求にはアップロード枠を使わない。
	w, r := c.Writer, c.Request
	key := r.Header.Get("Idempotency-Key")
	if !uuidPattern.MatchString(key) {
		fail(c, invalid)
		return
	}

	// 取得した枠は、読み取り・保存の成功と失敗のどちらでも返却する。
	release, limit := s.jobs.ReserveUpload()
	if limit.Code != "" {
		fail(c, limit)
		return
	}
	defer release()

	// multipart 全体を制限し、一時ファイルを作らずに画像の要件を検証する。
	r.Body = http.MaxBytesReader(w, r.Body, maxImage+(64<<10))
	imageID, language, mediaType, data, failure := readCrop(r)
	if failure.Code != "" {
		fail(c, failure)
		return
	}

	// 認証で確定した所有者と正規化したキーを使い、画像の再送を同じ受付に結び付ける。
	result, failure := s.jobs.Enqueue(
		c.GetInt64("owner"),
		strings.ToLower(key),
		imageID,
		language,
		mediaType,
		data,
	)
	if failure.Code != "" {
		fail(c, failure)
		return
	}

	// 保存に成功した場合だけ、同じジョブを照会できる Location を返す。
	c.Header("Location", api+"/ocr-jobs/"+result.ID)
	respond(c, 202, result)
}

// readCrop は multipart から画像 ID・言語・媒体型・画像を読み取る。
// 宣言型と画像ヘッダーが一致し、バイト数と画素寸法が上限内の画像だけを返す。
// パートの不正は invalid、媒体型の不正は 415、サイズの超過は 413 として返す。
func readCrop(r *http.Request) (id, language, mediaType string, imageBytes []byte, failure jobs.Failure) {
	reader, err := r.MultipartReader()
	if err != nil {
		return "", "", "", nil, jobs.Failure{Code: "UNSUPPORTED_IMAGE"}
	}

	seen := make(map[string]bool, 3)

	// 画像と短いフィールドを個別に制限する。宣言された画像タイプを別途検証する。
	for {
		part, err := reader.NextPart()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", "", "", nil, cropReadFailure(err)
		}

		// 同じパートの再定義で先に読んだ値が上書きされるのを防ぐ。
		name := part.FormName()
		if seen[name] || len(seen) == 3 {
			return "", "", "", nil, invalid
		}
		seen[name] = true
		switch name {
		case "image":
			mediaType = part.Header.Get("Content-Type")
			if mediaType != "image/png" && mediaType != "image/jpeg" {
				return "", "", "", nil, jobs.Failure{Code: "UNSUPPORTED_IMAGE"}
			}
			imageBytes, err = io.ReadAll(io.LimitReader(part, maxImage+1))
			if len(imageBytes) > maxImage {
				return "", "", "", nil, jobs.Failure{Code: "IMAGE_TOO_LARGE"}
			}
		case "imageId", "sourceLanguage":
			var value []byte
			value, err = io.ReadAll(io.LimitReader(part, 129))
			if len(value) > 128 {
				return "", "", "", nil, invalid
			}
			if name == "imageId" {
				id = strings.ToLower(string(value))
			} else {
				language = string(value)
			}
		default:
			return "", "", "", nil, invalid
		}
		if err != nil {
			return "", "", "", nil, cropReadFailure(err)
		}
	}

	// 画素の完全な展開を避けて、実画像のヘッダーと寸法を確認する。
	if !uuidPattern.MatchString(id) ||
		(language != "ja" && language != "ko" && language != "en") ||
		len(imageBytes) == 0 {
		return "", "", "", nil, invalid
	}

	config, format, err := image.DecodeConfig(bytes.NewReader(imageBytes))
	if err != nil || "image/"+format != mediaType {
		return "", "", "", nil, jobs.Failure{Code: "UNSUPPORTED_IMAGE"}
	}
	if config.Width < 1 || config.Height < 1 ||
		config.Width > 3072 || config.Height > 3072 {
		return "", "", "", nil, jobs.Failure{Code: "IMAGE_TOO_LARGE"}
	}
	return id, language, mediaType, imageBytes, jobs.Failure{}
}

// cropReadFailure は本文サイズ超過と通常の入力エラーを区別する。
func cropReadFailure(err error) jobs.Failure {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return jobs.Failure{Code: "IMAGE_TOO_LARGE"}
	}
	return invalid
}

// read は認証済み所有者のジョブを取得し、DELETE の場合は取消を依頼する。
// 取得は 200 と公開状態を返し、成立した取消は本文のない 204 を返す。
func (s handlers) read(c *gin.Context) {
	id := c.Param("id")
	if !uuidPattern.MatchString(id) {
		fail(c, invalid)
		return
	}

	// 同じ所有者確認を取得と取消に適用し、要求メソッドだけで操作を切り替える。
	cancelling := c.Request.Method == http.MethodDelete
	view, failure := s.jobs.Inspect(c.GetInt64("owner"), strings.ToLower(id), cancelling)
	if failure.Code != "" {
		fail(c, failure)
	} else if cancelling {
		respond(c, 204, nil)
	} else {
		respond(c, 200, view)
	}
}

// translate は認証済みの所有者が選んだテキストを OCR ジョブから独立して翻訳する。
// JSON と公開制約を満たす入力だけを上流へ渡し、容量制限時は再試行可能な 429 を返す。
func (s handlers) translate(c *gin.Context) {
	// 帯域と処理時間を使う前に JSON の媒体型と上限を確認し、境界入力を正規化する。
	w, r := c.Writer, c.Request
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		fail(c, jobs.Failure{Code: "UNSUPPORTED_IMAGE"})
		return
	}
	var input jobs.Translation
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	if c.ShouldBindWith(&input, translationBinding{}) != nil || !validTranslation(input) {
		fail(c, invalid)
		return
	}
	input.ID = strings.ToLower(input.ID)

	// モデルを呼び出す前に全体とアカウントそれぞれの呼び出し量を制限する。
	result, failure := s.jobs.Translate(r.Context(), c.GetInt64("owner"), input)
	if failure.Code != "" {
		fail(c, failure)
		return
	}
	respond(c, 200, result)
}

type translationBinding struct{}

// Name はGinの本文バインダーを識別する。
func (translationBinding) Name() string {
	return "capture-translation-json"
}

// Bind は上限付きリクエストからJSONオブジェクトをちょうど一つ読む。
func (translationBinding) Bind(r *http.Request, target any) error {
	decoder := json.NewDecoder(r.Body)
	if err := decoder.Decode(target); err != nil {
		return err
	}

	// 先頭 JSON だけが正しい複数値の本文を受け付けず、同じリクエストの終端まで確認する。
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("expected a single JSON request")
	}
	return nil
}

// validTranslation は UUID、翻訳モード、対応言語方向、区間数と文字数を検証する。
// 区間 ID の重複、空白のみの本文、本文と文脈の合計上限超過では false を返す。
func validTranslation(input jobs.Translation) bool {
	// 対応する要求と区間数だけを受け付け、拒否する要求では区間を走査しない。
	pair := input.Source + ">" + input.Target
	if !uuidPattern.MatchString(input.ID) ||
		(input.Mode != "PREVIEW" && input.Mode != "STILL") ||
		(pair != "ja>ko" && pair != "ko>ja" && pair != "en>ko") ||
		len(input.Segments) < 1 ||
		len(input.Segments) > 12 {
		return false
	}

	// 区間別の条件を確認しながら、本文と文脈を同じ単位で合計する。
	seen := make(map[string]bool)
	total := 0
	for _, segment := range input.Segments {
		length := utf8.RuneCountInString(segment.Text)
		if !segmentID.MatchString(segment.ID) ||
			seen[segment.ID] ||
			length > 500 ||
			strings.TrimSpace(segment.Text) == "" {
			return false
		}
		seen[segment.ID] = true
		total += length
		if segment.Context != nil {
			length = utf8.RuneCountInString(*segment.Context)
			if length > 500 || strings.TrimSpace(*segment.Context) == "" {
				return false
			}
			total += length
		}
	}
	return total <= 4000
}
