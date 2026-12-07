package upstream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/KrumiChan/CatPjt-TranslaCat-capture/internal/jobs"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strings"
	"time"
	"unicode/utf16"
)

// Client は決められた画像認識と翻訳の上流だけを呼び出す。
type Client struct {
	client *http.Client
	base   string
	key    string
}

const ocrCallTimeout = 8 * time.Second

// New は検証済みの上流 URL・資格情報と、リダイレクトを許さないクライアントを受け取る。
func New(client *http.Client, base, key string) Client {
	return Client{client: client, base: base, key: key}
}

var errLargeResponse = errors.New("upstream response exceeds limit")

// post は呼び出し元の期限と AI 専用キーを使って、既存の画像処理 API に送信する。
// 200 の本文だけ最大 limit バイトで返す。ほかの HTTP 応答は本文を読まずステータスを返す。
func (u Client) post(ctx context.Context, path, media string, body *bytes.Buffer, limit int64) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", u.base+"/api/v1/camera-translation/"+path, body)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", media)
	req.Header.Set("X-API-KEY", u.key)
	response, err := u.client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer response.Body.Close()

	// 上流のエラー本文を持ち回らず、呼び出し側が公開コードへ変換できる情報だけを返す。
	if response.StatusCode != http.StatusOK {
		return nil, response.StatusCode, nil
	}

	// 上限より 1 バイト多く読んで、ちょうど上限の応答と超過を区別する。
	data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if int64(len(data)) > limit {
		return nil, response.StatusCode, errLargeResponse
	}
	return data, response.StatusCode, err
}

// Recognize は画像 ID・言語・画像を既存 AI へ送り、検証した OCR JSON を返す。
// 失敗時は JSON を返さず、変換した公開用の失敗コードを返す。
func (u Client) Recognize(parent context.Context, id, language, media string, image []byte) (json.RawMessage, string) {
	// 既存AIのmultipartフィールドと呼び出しごとの時間上限を適用する。
	ctx, cancel := context.WithTimeout(parent, ocrCallTimeout)
	defer cancel()

	// 利用者の元ファイル名を送らず、媒体型に対応する固定名で multipart を組み立てる。
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	filename := "crop.jpg"
	if media == "image/png" {
		filename = "crop.png"
	}
	headers := textproto.MIMEHeader{
		"Content-Disposition": {mimeDisposition(filename)},
		"Content-Type":        {media},
	}
	part, err := writer.CreatePart(headers)
	if err != nil {
		return nil, "OCR_UNAVAILABLE"
	}
	_, _ = part.Write(image)
	_ = writer.WriteField("imageId", id)
	_ = writer.WriteField("sourceLanguage", language)
	_ = writer.Close()

	// multipart の終端を確定してから送信し、上流の本文上限も指定する。
	data, status, err := u.post(ctx, "ocr", writer.FormDataContentType(), &body, 1<<20)

	// 上流本文の詳細を公開せず、入力の帰属と座標を確認する。
	switch {
	case errors.Is(err, context.DeadlineExceeded) || status == 504:
		return nil, "OCR_DEADLINE_EXCEEDED"
	case status == 400 || status == 413 || status == 415 || status == 422:
		return nil, "OCR_DECODE_FAILED"
	case err != nil || status != 200 || !validOCRResult(data, id):
		return nil, "OCR_UNAVAILABLE"
	default:
		return data, ""
	}
}

// mimeDisposition は固定ファイル名を使う画像パートを示す。
func mimeDisposition(filename string) string {
	return "form-data; name=\"image\"; filename=\"" + filename + "\""
}

// Translate は検証済みの翻訳入力を AI に渡し、入力と同じ順序のセグメント結果を返す。
// 通信や期限の異常はリクエスト全体の失敗、欠落・重複のある応答は個別の失敗として表す。
func (u Client) Translate(parent context.Context, input jobs.Translation) (jobs.Translations, jobs.Failure) {
	// 操作中に表示する PREVIEW は、静止画向け処理より短い待ち時間で終了させる。
	timeout := 10 * time.Second
	if input.Mode == "PREVIEW" {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	// 上流が正常応答できたときだけ、個別の結果を照合する段階へ進む。
	encoded, _ := json.Marshal(input)
	data, status, err := u.post(ctx, "segments", "application/json", bytes.NewBuffer(encoded), 1<<20)
	if errors.Is(err, context.DeadlineExceeded) || status == 504 {
		return jobs.Translations{}, jobs.Failure{Code: "DEADLINE_EXCEEDED"}
	}
	if err != nil || status != 200 {
		return jobs.Translations{}, jobs.Failure{Code: "TEMPORARILY_UNAVAILABLE"}
	}

	// 一意なモデル項目を入力のIDに突き合わせる。
	var fromAI jobs.Translations
	candidates := make(map[string]jobs.TranslatedSegment)
	duplicates := make(map[string]bool)
	if json.Unmarshal(data, &fromAI) == nil && input.ID == fromAI.ID {
		for _, value := range fromAI.Segments {
			if _, exists := candidates[value.ID]; exists {
				duplicates[value.ID] = true
			}
			candidates[value.ID] = value
		}
	}

	// AI の返却順ではなく、受け付けた ID の順で公開結果を再構成する。
	output := jobs.Translations{ID: input.ID, Segments: make([]jobs.TranslatedSegment, 0, len(input.Segments))}
	for _, request := range input.Segments {
		item := candidates[request.ID]
		if duplicates[request.ID] || !validTranslationResult(item) {
			code := "INVALID_MODEL_OUTPUT"
			item = jobs.TranslatedSegment{ID: request.ID, Status: "FAILED", ErrorCode: &code}
		}
		output.Segments = append(output.Segments, item)
	}
	return output, jobs.Failure{}
}

// validTranslationResult は公開契約の成功と一時失敗だけを通す。
func validTranslationResult(item jobs.TranslatedSegment) bool {
	switch item.Status {
	case "TRANSLATED":
		return item.Text != nil && item.ErrorCode == nil && strings.TrimSpace(*item.Text) != "" &&
			len(utf16.Encode([]rune(*item.Text))) <= 10000
	case "FAILED":
		return item.Text == nil && item.ErrorCode != nil && *item.ErrorCode == "SEGMENT_TEMPORARILY_UNAVAILABLE"
	default:
		return false
	}
}

type ocrRegion struct {
	ID         string          `json:"segmentId"`
	Text       string          `json:"sourceText"`
	Mode       string          `json:"writingMode"`
	Order      *int            `json:"readingOrder"`
	Confidence json.RawMessage `json:"confidence"`
	Polygon    [][]*float64    `json:"polygon"`
}

type ocrResult struct {
	Schema      int    `json:"schemaVersion"`
	ID          string `json:"imageId"`
	Coordinates string `json:"coordinateSpace"`
	Status      string `json:"status"`
	Image       struct {
		Width  int        `json:"widthPx"`
		Height int        `json:"heightPx"`
		Matrix []*float64 `json:"inputToImage"`
	} `json:"image"`
	Regions []ocrRegion                               `json:"regions"`
	Engine  struct{ Provider, Model, Version string } `json:"engine"`
}

// validOCRResult は画像 ID、スキーマ、座標系、検出領域を確認して公開できるか判定する。
// 上流の認識内容が正しいかではなく、クライアントが結果を安全に描画できる形式かを検査する。
func validOCRResult(data []byte, imageID string) bool {
	var result ocrResult
	if json.Unmarshal(data, &result) != nil ||
		result.Schema != 1 || result.ID != imageID || result.Coordinates != "image-pixels-top-left" ||
		(result.Status != "OK" && result.Status != "NO_TEXT" && result.Status != "UNCERTAIN") ||
		result.Regions == nil || len(result.Regions) > 1000 ||
		(result.Status == "OK" && len(result.Regions) == 0) ||
		(result.Status == "NO_TEXT" && len(result.Regions) != 0) ||
		strings.TrimSpace(result.Engine.Provider) == "" ||
		strings.TrimSpace(result.Engine.Model) == "" || strings.TrimSpace(result.Engine.Version) == "" {
		return false
	}

	// 正規画像への変換には有効な寸法と逆変換可能なアフィン行列が必要。
	width, height, matrix := result.Image.Width, result.Image.Height, result.Image.Matrix
	if width < 1 || width > 3072 || height < 1 || height > 3072 || len(matrix) != 6 {
		return false
	}
	for _, value := range matrix {
		if value == nil {
			return false
		}
	}
	determinant := *matrix[0]**matrix[4] - *matrix[1]**matrix[3]
	if math.IsInf(determinant, 0) || math.IsNaN(determinant) || math.Abs(determinant) < 1e-12 {
		return false
	}

	// 表示順は連番で、ポリゴンは左上から時計回りの四点を要求する。
	ids := make(map[string]bool)
	order := make(map[int]bool)
	for _, region := range result.Regions {
		if strings.TrimSpace(region.ID) == "" || ids[region.ID] || strings.TrimSpace(region.Text) == "" ||
			region.Order == nil || *region.Order < 0 || *region.Order >= len(result.Regions) || order[*region.Order] ||
			!validRegion(region, width, height) {
			return false
		}
		ids[region.ID], order[*region.Order] = true, true
	}
	return true
}

// validRegion は一件の OCR 領域を、画像の画素幅・高さに対して検証する。
// 公開する四角形は左上からの点順と方向を満たし、欠損や画像外の座標を含まない。
func validRegion(region ocrRegion, width, height int) bool {
	switch region.Mode {
	case "horizontal-ltr", "horizontal-rtl", "vertical-rtl", "vertical-ltr", "unknown":
	default:
		return false
	}

	// 信頼度の null を許す一方、数値は 0–1 の範囲とする。
	var confidence *float64
	if json.Unmarshal(region.Confidence, &confidence) != nil ||
		(confidence != nil && (*confidence < 0 || *confidence > 1)) || len(region.Polygon) != 4 {
		return false
	}

	// 不足している座標を参照せず、四点が有効な実数の座標として揃っていることを検証する。
	var points [4][2]float64
	for i, point := range region.Polygon {
		if len(point) != 2 || point[0] == nil || point[1] == nil ||
			*point[0] < 0 || *point[0] > float64(width) || *point[1] < 0 || *point[1] > float64(height) {
			return false
		}
		points[i] = [2]float64{*point[0], *point[1]}
	}

	// 各辺の外積と始点を確認し、逆順や反転した点列を描画側へ渡さない。
	first := points[0]
	for i, a := range points {
		b, c := points[(i+1)%4], points[(i+2)%4]
		cross := (b[0]-a[0])*(c[1]-a[1]) - (b[1]-a[1])*(c[0]-a[0])
		if cross <= 0 || a[1] < first[1] || (a[1] == first[1] && a[0] < first[0]) {
			return false
		}
	}
	return true
}
