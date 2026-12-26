// Package jobs は画像認識の短命な作業と、選択テキスト翻訳の実行を管理する。
package jobs

import (
	"encoding/json"
	"time"
)

// Failure は公開コードと再試行指示を返す。空のコードは成功を表す。
type Failure struct {
	Code       string
	RetryAfter string
	Reason     string
}

// Accepted は再送されても同じジョブと有効期限を示す。
type Accepted struct {
	ID      string    `json:"jobId"`
	Status  string    `json:"status"`
	Expires time.Time `json:"expiresAt"`
}

// View は所有者が読み取れる最新状態と結果を示す。
type View struct {
	Accepted
	Result    json.RawMessage `json:"result"`
	ErrorCode *string         `json:"errorCode"`
}

// Segment は一つの翻訳対象と必要最小限の文脈を表す。
type Segment struct {
	ID      string  `json:"id"`
	Text    string  `json:"text"`
	Context *string `json:"context,omitempty"`
}

// Translation は OCR と独立して実行する選択テキストの翻訳要求。
type Translation struct {
	ID       string    `json:"requestId"`
	Mode     string    `json:"mode"`
	Source   string    `json:"sourceLanguage"`
	Target   string    `json:"targetLanguage"`
	Segments []Segment `json:"segments"`
}

// TranslatedSegment は成功または失敗した一つの区間を示す。
type TranslatedSegment struct {
	ID        string  `json:"id"`
	Status    string  `json:"status"`
	Text      *string `json:"translatedText"`
	ErrorCode *string `json:"errorCode"`
}

// Translations は要求の識別子と区間別の結果を返す。
type Translations struct {
	ID       string              `json:"requestId"`
	Segments []TranslatedSegment `json:"segments"`
}

// Timeout は翻訳枠の再試行案内と AI の呼び出し期限を同じ値にする。
func (input Translation) Timeout() time.Duration {
	if input.Mode == "PREVIEW" {
		return 5 * time.Second
	}
	return 10 * time.Second
}
