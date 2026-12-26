# TranslaCat Capture

카메라와 스크린샷의 단발 번역 및 비동기 OCR을 처리합니다. Core 세션과 AI OCR은 HTTP 어댑터로 연결하며, 촬영 결과를 단어장에 저장하려는 클라이언트는 단어장 API를 사용합니다.

- 기술 스택 Go · Gin

## 로컬 실행

```sh
go test -mod=readonly ./...
go run -mod=readonly .
```

`TRANSLACAT_SESSION_URL`, `CAPTURE_AI_URL`, `CAPTURE_AI_API_KEY`, `CAPTURE_LISTEN_ADDR`를 실행 환경에서 설정합니다. 진행 중인 OCR 작업은 프로세스의 임시 상태입니다. 개발·검증에는 합성 데이터와 전용 자격을 사용합니다.

## 선택 기능 분리

`CAPTURE_OCR_ENABLED`와 `CAPTURE_TRANSLATION_ENABLED`는 각각 미설정 또는 `true`가 기본이며 `false`로 해당 기능을 끕니다. 하나라도 활성화하면 기존 AI 주소와 키가 필수입니다. 둘 다 끄면 AI 설정 없이 기동하며 세션 검증과 복제본 검사는 그대로 적용합니다. 잘못된 플래그는 기동 오류입니다.

비활성 기능의 유효한 POST는 503 `TEMPORARILY_UNAVAILABLE`로 거부합니다. OCR 조회·취소와 만료 정리는 AI에 의존하지 않습니다. 이 설정은 기동 시 읽으므로 이전 프로세스의 작업을 승계하거나 무중단 전환에 사용할 수 없습니다. 변경과 복귀 전에 아래의 15분 보존 조건을 충족해야 합니다.

## OCR 접수와 보관

프로세스마다 대기·실행을 합쳐 16건, 계정마다 동시 2건과 최근 1분 동안 신규 10건을 허용합니다. 원본은 실행 종료·취소·20초 기한에 맞춰 해제합니다. 재전송 키와 조회 상태는 접수부터 15분 동안 최대 4,096건 보관합니다. 결과 본문 예산은 총 256 MiB입니다. 접수 시 1 MiB를 예약하고 성공 시 실제 크기만 남깁니다. 실패·취소 시 예약을 돌려주고, 완료 후 취소하면 결과도 제거합니다. 이 예산에는 입력 이미지와 서버의 나머지 메모리가 포함되지 않습니다.

429의 기존 `RATE_LIMITED` 본문을 유지합니다. `Retry-After`는 재판정까지 올림한 초이며 실행 중인 작업의 조기 완료나 결과 크기에 따라 달라질 수 있습니다. 게이트웨이는 이 헤더와 `X-TranslaCat-Retry-Reason`을 전달합니다. 계정 한도는 `OWNER_ACTIVE`·`OWNER_MINUTE`, 프로세스 한도는 `ACTIVE`·`TICKETS`·`RESULT_BYTES`, 업로드는 `UPLOAD`, 번역은 `TRANSLATION`·`TRANSLATION_MINUTE`·`TRANSLATION_OWNERS`로 구분합니다.

## 복제본 라우팅

기본값은 단일 프로세스입니다. 여러 대를 쓰려면 모든 인스턴스에 같은 양의 정수 `CAPTURE_REPLICA_COUNT`를 지정하고, 0부터 대수 미만까지 각 `CAPTURE_REPLICA_SLOT`을 한 프로세스에만 배정합니다. 게이트웨이에서 검증한 양의 정수 `userId % CAPTURE_REPLICA_COUNT`로 OCR 생성·재전송·조회·취소를 모두 분배합니다. 클라이언트 제공 ID나 슬롯은 신뢰하지 않습니다. 잘못 전달된 요청은 503으로 거부하고 내부 라우팅용 응답 헤더 `X-TranslaCat-OCR-Slot`에 대상 번호를 보냅니다. 외부 응답에서 이 헤더를 제거합니다.

작업과 재전송 정보는 프로세스 메모리에만 존재합니다. 다른 슬롯으로 장애 조치하거나 동일 슬롯을 중복 기동하지 않습니다. 재배치·증설·롤백 전 신규 접수를 멈추고 기존 경로에서 마지막 접수 후 15분까지 조회와 취소를 처리한 뒤 전환합니다. 예기치 않은 재시작으로 잃은 작업은 복구되지 않습니다.

## 검증 상태

맥미니에서 카메라·스크린샷 OCR과 동시 재접수, 단어장 장애 격리를 확인했습니다. 도쿄 운영 이전은 Linux amd64 12GB와 실제 공급자·저장소 검증을 통과한 뒤 진행합니다.

[TranslaCat 공통 문서](https://github.com/KrumiChan/CatPjt-TranslaCat-docs)
