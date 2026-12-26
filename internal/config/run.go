package config

import (
	"context"
	"errors"
	"github.com/KrumiChan/CatPjt-TranslaCat-capture/internal/adapters/upstream"
	"github.com/KrumiChan/CatPjt-TranslaCat-capture/internal/httpapi"
	"github.com/KrumiChan/CatPjt-TranslaCat-capture/internal/jobs"
	"github.com/gin-gonic/gin"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// Run は認証先と AI の設定を検証し、OCR と翻訳の HTTP サービスを開始する。
// 終了シグナルはバックグラウンド処理に伝播し、HTTP 側の終了には最大 15 秒の猶予を与える。
func Run() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 既知の上流に限定し、リダイレクト先へ認証情報を転送しない。
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	sessionURL := endpoint("TRANSLACAT_SESSION_URL")

	// 有効な機能だけに AI を渡す。片方でも利用する場合は従来どおり接続先とキーを必須にする。
	ocr := enabled("CAPTURE_OCR_ENABLED")
	translation := enabled("CAPTURE_TRANSLATION_ENABLED")
	var recognizer jobs.Recognizer
	var translator jobs.Translator
	if ocr || translation {
		base := strings.TrimRight(endpoint("CAPTURE_AI_URL"), "/")
		key := os.Getenv("CAPTURE_AI_API_KEY")
		if key == "" {
			log.Fatal("CAPTURE_AI_API_KEY is required")
		}
		clientAI := upstream.New(client, base, key)
		if ocr {
			recognizer = clientAI
		}
		if translation {
			translator = clientAI
		}
	}

	// 片方だけの指定を単独運転とみなすと再送を別プロセスが受理できるため、起動前に拒否する。
	partition, err := httpapi.ParseReplica(os.Getenv("CAPTURE_REPLICA_COUNT"), os.Getenv("CAPTURE_REPLICA_SLOT"))
	if err != nil {
		log.Fatal(err)
	}

	// 上流設定の確認後にワーカーを起動し、指定されていない待受先はローカルに限定する。
	gin.SetMode(gin.ReleaseMode)
	svc := jobs.NewServiceWithModels(ctx, recognizer, translator, jobs.NewMemoryStore())
	addr := os.Getenv("CAPTURE_LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8081"
	}

	// リクエストの読み取りとアイドル接続を制限し、終了時は受付を先に止める。
	server := &http.Server{
		Addr:              addr,
		Handler:           httpapi.RoutesForReplica(svc, httpapi.SessionVerifier(client, sessionURL), partition),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       jobs.UploadTimeout,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       30 * time.Second,
	}

	// 作業コンテキストの終了後も HTTP に終了猶予を与え、終了処理を待ってから main を返す。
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

// enabled は未設定時の既存機能を維持し、明示的な false だけを無効化とする。
func enabled(name string) bool {
	switch os.Getenv(name) {
	case "", "true":
		return true
	case "false":
		return false
	default:
		log.Fatalf("%s must be true or false", name)
		return false
	}
}

// endpoint は環境変数から HTTPS またはローカル検証用 HTTP の接続先を取得する。
// 不正な URL は起動失敗とし、資格や補助パラメータ付きの接続先を使わない。
func endpoint(name string) string {
	raw := os.Getenv(name)
	// 接続前の設定検証だけを行う。認証付き URL やローカル以外の平文 HTTP を起動時に拒否する。
	u, err := url.Parse(raw)
	if err != nil ||
		u.Hostname() == "" ||
		u.User != nil || u.Fragment != "" || u.RawQuery != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" &&
			(u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1" || u.Hostname() == "::1"))) {
		log.Fatalf("%s must be an HTTPS URL or loopback HTTP URL", name)
	}
	return raw
}
