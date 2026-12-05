package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"image"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"mime"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
)

const maxImage = 8 << 20

var segmentID = regexp.MustCompile("^[A-Za-z0-9_-]{1,64}$")

type segment struct {
	ID      string  `json:"id"`
	Text    string  `json:"text"`
	Context *string `json:"context,omitempty"`
}

type translation struct {
	ID       string    `json:"requestId"`
	Mode     string    `json:"mode"`
	Source   string    `json:"sourceLanguage"`
	Target   string    `json:"targetLanguage"`
	Segments []segment `json:"segments"`
}

type translatedSegment struct {
	ID        string  `json:"id"`
	Status    string  `json:"status"`
	Text      *string `json:"translatedText"`
	ErrorCode *string `json:"errorCode"`
}

type translations struct {
	ID       string              `json:"requestId"`
	Segments []translatedSegment `json:"segments"`
}

// routes は公開RESTパスを維持し、すべての作業を現在の認証主体に限定する。
func (s *service) routes(auth verify) http.Handler {
	router := gin.New()
	router.RedirectTrailingSlash = false
	router.HandleMethodNotAllowed = true
	_ = router.SetTrustedProxies(nil)
	router.Use(gin.CustomRecoveryWithWriter(io.Discard, func(c *gin.Context, _ any) {
		c.Abort()
		fail(c, unavailable)
	}))
	router.GET("/healthz", func(c *gin.Context) { respond(c, 204, nil) })
	group := router.Group(api, requireSession(auth))
	group.POST("/ocr-jobs", s.create)
	group.GET("/ocr-jobs/:id", s.read)
	group.DELETE("/ocr-jobs/:id", s.read)
	group.POST("/translations", s.translate)
	return router
}

// requireSession は検証済みのアカウントIDだけをハンドラへ渡す。
func requireSession(auth verify) gin.HandlerFunc {
	return func(c *gin.Context) {
		owner, failure := auth(c.Request)
		if failure.status != 0 {
			c.Abort()
			fail(c, failure)
			return
		}
		c.Set("owner", owner)
		c.Next()
	}
}

// create は受信ファイルを上限付きで読み、公開ポーリングURLとそのTTLを返す。
func (s *service) create(c *gin.Context) {
	w, r := c.Writer, c.Request
	key := r.Header.Get("Idempotency-Key")
	if !uuidPattern.MatchString(key) {
		fail(c, invalid)
		return
	}
	select {
	case s.uploads <- struct{}{}:
		defer func() { <-s.uploads }()
	default:
		fail(c, problem{429, "RATE_LIMITED", "5"})
		return
	}

	// multipartをストリームで処理し、一時ファイルを生成しない。
	r.Body = http.MaxBytesReader(w, r.Body, maxImage+(64<<10))
	imageID, language, mediaType, data, failure := readCrop(r)
	if failure.status != 0 {
		fail(c, failure)
		return
	}
	result, failure := s.repository.enqueue(c.GetInt64("owner"), strings.ToLower(key), imageID, language, mediaType, data)
	if failure.status != 0 {
		fail(c, failure)
		return
	}
	c.Header("Location", api+"/ocr-jobs/"+result.ID)
	respond(c, 202, result)
}

// readCrop はサイズ、メディア型、画素上限を検証した画像だけを取り出す。
func readCrop(r *http.Request) (id, language, mediaType string, imageBytes []byte, failure problem) {
	reader, err := r.MultipartReader()
	if err != nil {
		return "", "", "", nil, problem{415, "UNSUPPORTED_IMAGE", ""}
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
		name := part.FormName()
		if seen[name] || len(seen) == 3 {
			return "", "", "", nil, invalid
		}
		seen[name] = true
		switch name {
		case "image":
			mediaType = part.Header.Get("Content-Type")
			if mediaType != "image/png" && mediaType != "image/jpeg" {
				return "", "", "", nil, problem{415, "UNSUPPORTED_IMAGE", ""}
			}
			imageBytes, err = io.ReadAll(io.LimitReader(part, maxImage+1))
			if len(imageBytes) > maxImage {
				return "", "", "", nil, problem{413, "IMAGE_TOO_LARGE", ""}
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
	if !uuidPattern.MatchString(id) || (language != "ja" && language != "ko" && language != "en") || len(imageBytes) == 0 {
		return "", "", "", nil, invalid
	}
	config, format, err := image.DecodeConfig(bytes.NewReader(imageBytes))
	if err != nil || "image/"+format != mediaType {
		return "", "", "", nil, problem{415, "UNSUPPORTED_IMAGE", ""}
	}
	if config.Width < 1 || config.Height < 1 || config.Width > 3072 || config.Height > 3072 {
		return "", "", "", nil, problem{413, "IMAGE_TOO_LARGE", ""}
	}
	return id, language, mediaType, imageBytes, problem{}
}

// cropReadFailure は本文サイズ超過と通常の入力エラーを区別する。
func cropReadFailure(err error) problem {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return problem{413, "IMAGE_TOO_LARGE", ""}
	}
	return invalid
}

// read は作業の取得と所有者による取消を処理する。
func (s *service) read(c *gin.Context) {
	id := c.Param("id")
	if !uuidPattern.MatchString(id) {
		fail(c, invalid)
		return
	}
	cancelling := c.Request.Method == http.MethodDelete
	view, failure := s.repository.get(c.GetInt64("owner"), strings.ToLower(id), cancelling)
	if failure.status != 0 {
		fail(c, failure)
	} else if cancelling {
		respond(c, 204, nil)
	} else {
		respond(c, 200, view)
	}
}

// translate はOCRの状態から独立して選択テキストを翻訳する。
func (s *service) translate(c *gin.Context) {
	w, r := c.Writer, c.Request
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		fail(c, problem{415, "UNSUPPORTED_IMAGE", ""})
		return
	}
	var input translation
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	if c.ShouldBindWith(&input, translationBinding{}) != nil || !validTranslation(input) {
		fail(c, invalid)
		return
	}
	input.ID = strings.ToLower(input.ID)

	// モデルを呼び出す前に全体とアカウントそれぞれの呼び出し量を制限する。
	select {
	case s.translates <- struct{}{}:
		defer func() { <-s.translates }()
	default:
		fail(c, problem{429, "RATE_LIMITED", "1"})
		return
	}
	if !s.reserveTranslation(c.GetInt64("owner"), time.Now()) {
		fail(c, problem{429, "RATE_LIMITED", "1"})
		return
	}
	result, failure := s.ai.translate(r.Context(), input)
	if failure.status != 0 {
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
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("expected a single JSON request")
	}
	return nil
}

// validTranslation は言語ペア、ID、コードポイントの上限を確認する。
func validTranslation(input translation) bool {
	pair := input.Source + ">" + input.Target
	if !uuidPattern.MatchString(input.ID) || (input.Mode != "PREVIEW" && input.Mode != "STILL") ||
		(pair != "ja>ko" && pair != "ko>ja" && pair != "en>ko") || len(input.Segments) < 1 || len(input.Segments) > 12 {
		return false
	}
	seen := make(map[string]bool)
	total := 0
	for _, segment := range input.Segments {
		length := utf8.RuneCountInString(segment.Text)
		if !segmentID.MatchString(segment.ID) || seen[segment.ID] || length > 500 || strings.TrimSpace(segment.Text) == "" {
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

// reserveTranslation は一分間のアカウント別予算を確保する。
func (s *service) reserveTranslation(owner int64, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.windows) >= 10000 {
		for id, limit := range s.windows {
			if !now.Before(limit.expires) {
				delete(s.windows, id)
			}
		}
	}
	current, exists := s.windows[owner]
	if !exists && len(s.windows) >= 10000 {
		return false
	}
	if !now.Before(current.expires) {
		current = window{expires: now.Add(time.Minute)}
	}
	if current.count >= 70 {
		return false
	}
	current.count++
	s.windows[owner] = current
	return true
}
