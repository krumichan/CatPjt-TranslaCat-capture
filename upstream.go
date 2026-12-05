package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strings"
	"time"
	"unicode/utf16"
)

type upstream struct {
	client *http.Client
	base   string
	key    string
}

var errLargeResponse = errors.New("upstream response exceeds limit")

// post は既存AIの認証とパスを用い、本文上限と締切を適用する。
func (u upstream) post(ctx context.Context, path, media string, body *bytes.Buffer, limit int64) ([]byte, int, error) {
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
	if response.StatusCode != http.StatusOK {
		return nil, response.StatusCode, nil
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if int64(len(data)) > limit {
		return nil, response.StatusCode, errLargeResponse
	}
	return data, response.StatusCode, err
}

// recognize は元のファイル名を含めず、画像一枚をOCRへ渡す。
func (u upstream) recognize(parent context.Context, id, language, media string, image []byte) (json.RawMessage, string) {
	// 既存AIのmultipartフィールドと呼び出しごとの時間上限を適用する。
	ctx, cancel := context.WithTimeout(parent, ocrCallTimeout)
	defer cancel()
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

// translate は入力のID順を維持し、欠落や異常なモデル応答を表現単位の失敗に変える。
func (u upstream) translate(parent context.Context, input translation) (translations, problem) {
	timeout := 10 * time.Second
	if input.Mode == "PREVIEW" {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	encoded, _ := json.Marshal(input)
	data, status, err := u.post(ctx, "segments", "application/json", bytes.NewBuffer(encoded), 1<<20)
	if errors.Is(err, context.DeadlineExceeded) || status == 504 {
		return translations{}, problem{504, "DEADLINE_EXCEEDED", ""}
	}
	if err != nil || status != 200 {
		return translations{}, unavailable
	}

	// 一意なモデル項目を入力のIDに突き合わせる。
	var fromAI translations
	candidates := make(map[string]translatedSegment)
	duplicates := make(map[string]bool)
	if json.Unmarshal(data, &fromAI) == nil && input.ID == fromAI.ID {
		for _, value := range fromAI.Segments {
			if _, exists := candidates[value.ID]; exists {
				duplicates[value.ID] = true
			}
			candidates[value.ID] = value
		}
	}
	output := translations{ID: input.ID, Segments: make([]translatedSegment, 0, len(input.Segments))}
	for _, request := range input.Segments {
		item := candidates[request.ID]
		if duplicates[request.ID] || !validTranslationResult(item) {
			code := "INVALID_MODEL_OUTPUT"
			item = translatedSegment{ID: request.ID, Status: "FAILED", ErrorCode: &code}
		}
		output.Segments = append(output.Segments, item)
	}
	return output, problem{}
}

// validTranslationResult は公開契約の成功と一時失敗だけを通す。
func validTranslationResult(item translatedSegment) bool {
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

// validOCRResult は画素座標の範囲と入力画像への帰属を確認する。
func validOCRResult(data []byte, imageID string) bool {
	var result ocrResult
	if json.Unmarshal(data, &result) != nil || result.Schema != 1 || result.ID != imageID || result.Coordinates != "image-pixels-top-left" ||
		(result.Status != "OK" && result.Status != "NO_TEXT" && result.Status != "UNCERTAIN") || result.Regions == nil ||
		len(result.Regions) > 1000 || (result.Status == "OK" && len(result.Regions) == 0) ||
		(result.Status == "NO_TEXT" && len(result.Regions) != 0) || strings.TrimSpace(result.Engine.Provider) == "" ||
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

// validRegion は一件のOCR領域の信頼度と四角形を検証する。
func validRegion(region ocrRegion, width, height int) bool {
	switch region.Mode {
	case "horizontal-ltr", "horizontal-rtl", "vertical-rtl", "vertical-ltr", "unknown":
	default:
		return false
	}
	var confidence *float64
	if json.Unmarshal(region.Confidence, &confidence) != nil ||
		(confidence != nil && (*confidence < 0 || *confidence > 1)) || len(region.Polygon) != 4 {
		return false
	}
	var points [4][2]float64
	for i, point := range region.Polygon {
		if len(point) != 2 || point[0] == nil || point[1] == nil ||
			*point[0] < 0 || *point[0] > float64(width) || *point[1] < 0 || *point[1] > float64(height) {
			return false
		}
		points[i] = [2]float64{*point[0], *point[1]}
	}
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
