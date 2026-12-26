package httpapi

import (
	"github.com/KrumiChan/CatPjt-TranslaCat-capture/internal/jobs"
	"github.com/gin-gonic/gin"
	"net/http"
	"time"
)

var invalid = jobs.Failure{Code: "INVALID_INPUT"}
var unavailable = jobs.Failure{Code: "TEMPORARILY_UNAVAILABLE"}

// statusFor はドメイン上の分類を後方互換のステータスとして送る。
func statusFor(code string) int {
	switch code {
	case "INVALID_INPUT":
		return http.StatusBadRequest
	case "AUTH_REQUIRED":
		return http.StatusUnauthorized
	case "NOT_FOUND":
		return http.StatusNotFound
	case "IDEMPOTENCY_CONFLICT":
		return http.StatusConflict
	case "IMAGE_TOO_LARGE":
		return http.StatusRequestEntityTooLarge
	case "UNSUPPORTED_IMAGE":
		return http.StatusUnsupportedMediaType
	case "RATE_LIMITED":
		return http.StatusTooManyRequests
	case "DEADLINE_EXCEEDED":
		return http.StatusGatewayTimeout
	default:
		return http.StatusServiceUnavailable
	}
}

// respond は公開エンベロープとキャッシュ抑止ヘッダーを返す。
func respond(c *gin.Context, status int, body any) {
	c.Header("Cache-Control", "no-store")
	if status == 204 {
		c.Status(status)
		return
	}

	// 本文がある応答だけ既存クライアントの形式と JST の日時で返す。
	c.JSON(status, gin.H{
		"resultCode": status,
		"message":    http.StatusText(status),
		"body":       body,
		"createDate": time.Now().In(time.FixedZone("JST", 9*3600)).Format("2006-01-02 15:04:05"),
	})
}

// fail は機密入力や上流のエラー本文を返さない。
func fail(c *gin.Context, failure jobs.Failure) {
	if failure.Reason != "" {
		c.Header("X-TranslaCat-Retry-Reason", failure.Reason)
	}
	if failure.RetryAfter != "" {
		c.Header("Retry-After", failure.RetryAfter)
	}
	respond(c, statusFor(failure.Code), gin.H{"errorCode": failure.Code})
}
