# TranslaCat Capture

카메라와 스크린샷의 단발 번역 및 비동기 OCR을 처리합니다. Core 세션과 AI OCR은 HTTP 어댑터로 연결하며, 촬영 결과를 단어장에 저장하려는 클라이언트는 단어장 API를 사용합니다.

- 기술 스택 Go · Gin

## 로컬 실행

```sh
go test -mod=readonly ./...
go run -mod=readonly .
```

`TRANSLACAT_SESSION_URL`, `CAPTURE_AI_URL`, `CAPTURE_AI_API_KEY`, `CAPTURE_LISTEN_ADDR`를 실행 환경에서 설정합니다. 진행 중인 OCR 작업은 프로세스의 임시 상태입니다. 개발·검증에는 합성 데이터와 전용 자격을 사용합니다.

## 검증 상태

맥미니에서 카메라·스크린샷 OCR과 동시 재접수, 단어장 장애 격리를 확인했습니다. 도쿄 운영 이전은 Linux amd64 12GB와 실제 공급자·저장소 검증을 통과한 뒤 진행합니다.

[TranslaCat 공통 문서](https://github.com/KrumiChan/CatPjt-TranslaCat-docs)
