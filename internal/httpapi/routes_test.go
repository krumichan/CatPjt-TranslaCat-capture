package httpapi

import (
	"github.com/KrumiChan/CatPjt-TranslaCat-capture/internal/jobs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestSessionMiddlewareStopsHandler は認証エラーがGinの保護ハンドラーに進まないことを検証する。
func TestSessionMiddlewareStopsHandler(t *testing.T) {
	// 準備: 失敗する照合と、呼ばれてはいけない作業リポジトリを登録する。
	handler := Routes(nil, func(*http.Request) (int64, jobs.Failure) { return 0, authRequired })
	request := httptest.NewRequest(http.MethodGet, api+"/ocr-jobs/aaaaaaaa-aaaa-4aaa-8aaa-000000000001", nil)
	response := httptest.NewRecorder()

	// 認証の失敗が公開ステータスとエラーコードになり、保護ルートを実行しないことを確認する。
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusUnauthorized || response.Header().Get("Cache-Control") != "no-store" ||
		!strings.Contains(response.Body.String(), "\"errorCode\":\"AUTH_REQUIRED\"") {
		t.Fatalf("response: %d, %v, %s", response.Code, response.Header(), response.Body.String())
	}
}
