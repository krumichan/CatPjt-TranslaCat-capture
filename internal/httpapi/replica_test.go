package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/png"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strconv"
	"testing"

	"github.com/KrumiChan/CatPjt-TranslaCat-capture/internal/jobs"
)

type blockedModel struct{ jobs.Model }

// Recognize は取消まで処理枠を維持し、担当外の要求が枠を消費しないか確認できるようにする。
func (blockedModel) Recognize(ctx context.Context, _, _, _ string, _ []byte) (json.RawMessage, string) {
	<-ctx.Done()
	return nil, "OCR_UNAVAILABLE"
}

// cropRequest は実際の multipart 受付を通る合成 PNG を作成する。
func cropRequest(t *testing.T, key string) *http.Request {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreatePart(textproto.MIMEHeader{
		"Content-Type":        {"image/png"},
		"Content-Disposition": {"form-data; name=\"image\"; filename=\"crop.png\""},
	})
	if err != nil || png.Encode(part, image.NewGray(image.Rect(0, 0, 1, 1))) != nil ||
		writer.WriteField("imageId", key) != nil || writer.WriteField("sourceLanguage", "ja") != nil ||
		writer.Close() != nil {
		t.Fatal("multipart fixture failed")
	}

	// キーと画像 ID の対応は同じ再送中に固定する。
	req := httptest.NewRequest("POST", api+"/ocr-jobs", &body)
	req.Header.Set("Content-Type", writer.FormDataContentType())
	req.Header.Set("Idempotency-Key", key)
	return req
}

// TestReplicaRoutes は二つの独立した保存先で誤配送と同じ所有者の再送を検証する。
func TestReplicaRoutes(t *testing.T) {
	for _, pair := range [][2]string{{"2", ""}, {"", "0"}, {"2", "2"}, {"0", "0"}, {"2", "-1"}} {
		if _, err := ParseReplica(pair[0], pair[1]); err == nil {
			t.Fatal("invalid partition accepted")
		}
	}

	// 本文や外部ヘッダーでは担当を変更できない。所有者 101 は 1 番に固定する。
	owner := int64(101)
	var replicas [2]http.Handler
	for i := range replicas {
		partition, err := ParseReplica("2", strconv.Itoa(i))
		if err != nil {
			t.Fatal(err)
		}
		s := jobs.NewService(t.Context(), blockedModel{}, jobs.NewMemoryStore())
		replicas[i] = RoutesForReplica(s, func(*http.Request) (int64, jobs.Failure) { return owner, jobs.Failure{} }, partition)
	}
	send := func(slot int, req *http.Request, status int) http.Header {
		req.Header.Set("X-TranslaCat-OCR-Slot", "0")
		response := httptest.NewRecorder()
		replicas[slot].ServeHTTP(response, req)
		if response.Code != status || (status == 503 && response.Header().Get("X-TranslaCat-OCR-Slot") != "1") {
			t.Fatalf("status %d, %s", response.Code, response.Body)
		}
		return response.Header()
	}

	// 誤配送では二重作成や偽の 404 を返さない。正しい宛先での所有者検査も維持する。
	key := "aaaaaaaa-aaaa-4aaa-8aaa-000000000001"
	send(0, cropRequest(t, key), 503)
	path := send(1, cropRequest(t, key), 202).Get("Location")
	if path == "" || send(1, cropRequest(t, key), 202).Get("Location") != path {
		t.Fatal("replay changed job")
	}
	send(0, httptest.NewRequest("GET", path, nil), 503)
	send(0, httptest.NewRequest("DELETE", path, nil), 503)
	owner = 103
	send(1, httptest.NewRequest("GET", path, nil), 404)
	owner = 101
	send(1, httptest.NewRequest("GET", path, nil), 200)

	// 二件の上限に達しても同じキーの再送は認め、取消後は新規受付を再開する。
	send(1, cropRequest(t, key[:35]+"2"), 202)
	headers := send(1, cropRequest(t, key[:35]+"3"), 429)
	if headers.Get("X-TranslaCat-Retry-Reason") != "OWNER_ACTIVE" || headers.Get("Retry-After") == "" {
		t.Fatal("retry guidance missing")
	}
	send(1, cropRequest(t, key), 202)
	send(1, httptest.NewRequest("DELETE", path, nil), 204)
	send(1, cropRequest(t, key[:35]+"3"), 202)
}
