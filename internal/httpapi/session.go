package httpapi

import (
	"context"
	"encoding/json"
	"github.com/KrumiChan/CatPjt-TranslaCat-capture/internal/jobs"
	"io"
	"net/http"
	"time"
)

var authRequired = jobs.Failure{Code: "AUTH_REQUIRED"}

// VerifySession はアクセストークンから認証済み所有者を取得する。
type VerifySession func(*http.Request) (int64, jobs.Failure)

// SessionVerifier は既存の認証先から正のアカウント ID を取得する検証関数を返す。
// 認証情報がない場合や拒否された場合は authRequired、通信や応答の異常は unavailable を返す。
func SessionVerifier(client *http.Client, endpoint string) VerifySession {
	return func(in *http.Request) (int64, jobs.Failure) {
		// 認証情報が無ければ先に拒否し、不要な上流照会を発生させない。
		authorization := in.Header.Get("Authorization")
		if authorization == "" {
			return 0, authRequired
		}

		// 呼び出し元のキャンセルを引き継ぎ、認証ヘッダーだけを最大 3 秒で照合する。
		ctx, cancel := context.WithTimeout(in.Context(), 3*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, "GET", endpoint, nil)
		if err != nil {
			return 0, unavailable
		}
		req.Header.Set("Authorization", authorization)
		resp, err := client.Do(req)
		if err != nil {
			return 0, unavailable
		}
		defer resp.Body.Close()

		// 認証先が明示的に拒否した場合は、通信障害や応答形式の違いと区別する。
		if resp.StatusCode == 401 || resp.StatusCode == 403 {
			return 0, authRequired
		}

		// HTTP 成功時だけ、制限した本文から公開プロフィールの識別子を読む。
		var session struct {
			ResultCode int `json:"resultCode"`
			Body       struct {
				ID int64 `json:"userId"`
			} `json:"body"`
		}
		if resp.StatusCode != 200 ||
			json.NewDecoder(io.LimitReader(resp.Body, 128<<10)).Decode(&session) != nil {
			return 0, unavailable
		}

		// 認証先の業務結果と有効な ID の両方が揃った場合だけ認証を成立させる。
		if session.ResultCode != 200 || session.Body.ID <= 0 {
			return 0, authRequired
		}
		return session.Body.ID, jobs.Failure{}
	}
}
