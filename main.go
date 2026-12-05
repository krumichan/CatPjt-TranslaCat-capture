// Package main は期限付きの画像OCRと選択テキストの翻訳を提供する。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
)

const api = "/api/v1/image-translation"

var uuidPattern = regexp.MustCompile("(?i)^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$")

type problem struct {
	status int
	code   string
	retry  string
}

var (
	invalid      = problem{400, "INVALID_INPUT", ""}
	unavailable  = problem{503, "TEMPORARILY_UNAVAILABLE", ""}
	authRequired = problem{401, "AUTH_REQUIRED", ""}
	missing      = problem{404, "NOT_FOUND", ""}
)

// main は既存のセッション確認とAIに接続し、停止時に処理中の画像を破棄する。
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 既知の上流に限定し、リダイレクト先へ認証情報を転送しない。
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	sessionURL := endpoint("TRANSLACAT_SESSION_URL")
	ai := upstream{client: client, base: strings.TrimRight(endpoint("CAPTURE_AI_URL"), "/"), key: os.Getenv("CAPTURE_AI_API_KEY")}
	if ai.key == "" {
		log.Fatal("CAPTURE_AI_API_KEY is required")
	}
	gin.SetMode(gin.ReleaseMode)
	svc := newService(ctx, ai, newMemoryJobs())
	addr := os.Getenv("CAPTURE_LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8081"
	}

	// リクエストの読み取りとアイドル接続を制限し、終了時は受付を先に止める。
	server := &http.Server{
		Addr: addr, Handler: svc.routes(sessionVerifier(client, sessionURL)),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second,
	}
	shutdownDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	log.Printf("capture listening on %s", addr)
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal("capture listener failed")
	}
	<-shutdownDone
}

// endpoint は起動時に認証先・AI先を検証する。
func endpoint(name string) string {
	raw := os.Getenv(name)
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" || u.RawQuery != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1" || u.Hostname() == "::1"))) {
		log.Fatalf("%s must be an HTTPS URL or loopback HTTP URL", name)
	}
	return raw
}

type verify func(*http.Request) (int64, problem)

// sessionVerifier は現在の公開セッションの資格だけを既存の認証先に渡す。
func sessionVerifier(client *http.Client, endpoint string) verify {
	return func(in *http.Request) (int64, problem) {
		authorization := in.Header.Get("Authorization")
		if authorization == "" {
			return 0, authRequired
		}

		// 本文・任意の主体ヘッダーの値からアカウントを決定しない。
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
		if resp.StatusCode == 401 || resp.StatusCode == 403 {
			return 0, authRequired
		}

		var session struct {
			ResultCode int `json:"resultCode"`
			Body       struct {
				ID int64 `json:"userId"`
			} `json:"body"`
		}
		if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 128<<10)).Decode(&session) != nil {
			return 0, unavailable
		}
		if session.ResultCode != 200 || session.Body.ID <= 0 {
			return 0, authRequired
		}
		return session.Body.ID, problem{}
	}
}

// respond は公開エンベロープとキャッシュ抑止ヘッダーを返す。
func respond(c *gin.Context, status int, body any) {
	c.Header("Cache-Control", "no-store")
	if status == 204 {
		c.Status(status)
		return
	}
	c.JSON(status, gin.H{
		"resultCode": status, "message": http.StatusText(status), "body": body,
		"createDate": time.Now().In(time.FixedZone("JST", 9*3600)).Format("2006-01-02 15:04:05"),
	})
}

// fail は機密入力や上流のエラー本文を返さない。
func fail(c *gin.Context, failure problem) {
	if failure.retry != "" {
		c.Header("Retry-After", failure.retry)
	}
	respond(c, failure.status, gin.H{"errorCode": failure.code})
}
