# 실시간 E2E 스트리밍 분석 파이프라인 (Real-time E2E Streaming Analytics Pipeline)

## 📌 프로젝트 개요 (Overview)
본 프로젝트는 **대규모 트래픽 환경에서 발생하는 클릭스트림 및 주문 이벤트를 실시간으로 수집, 정제, 분석하여 즉각적인 비즈니스 인사이트와 시스템 이상 징후를 감지하는 End-to-End 스트리밍 파이프라인**입니다. 

현대 데이터 엔지니어링의 핵심 기술 스택인 **Kafka**, **Apache Flink**, 그리고 **ClickHouse**를 결합하여 정확도와 지연 시간(Accuracy vs Latency) 사이의 트레이드오프를 제어하고, **Exactly-Once** 처리 매커니즘을 통해 데이터의 정합성을 보장하도록 설계되었습니다.

---

## 🏗️ 시스템 구조 및 데이터 흐름 (System Architecture & Data Flow)

본 프로젝트는 이벤트의 생성부터 최종 시각화 및 알림까지 완전한(End-to-End) 데이터 파이프라인 구조를 가집니다.

### 🔄 데이터 흐름도 (Data Flow)
1. **이벤트 생성 (Producer)**: 파이썬 스크립트가 가상의 유저 트래픽(클릭스트림, 주문) 이벤트 데이터를 생성하여 Kafka Raw 토픽으로 전송합니다.
2. **이벤트 버퍼링 (Kafka)**: Kafka가 데이터를 임시 저장하고 분산 브로커 환경에서 안정적으로 스트림 큐를 유지합니다.
3. **실시간 스트림 처리 (Flink)**: Flink JobManager/TaskManager가 Kafka로부터 데이터를 컨슘하여 다음 프로세스를 수행합니다.
   - 데이터 파싱 및 유효성 검사 (이상 데이터는 DLQ로 분기)
   - 워터마크(Watermark)를 적용해 지연 도착(Late Data) 이벤트 처리
   - 1분 단위 윈도우(Tumbling Window)로 실시간 매출 및 이벤트 카운트 집계
   - 처리 결과를 다시 Kafka의 집계 토픽(Metrics, Alerts, DLQ)으로 전송 (Exactly-Once 보장)
4. **빠른 OLAP 저장 (ClickHouse)**: ClickHouse의 Kafka Engine 테이블이 Kafka 통합 토픽을 컨슘하여 Materialized View를 통해 실제 조회용 테이블(AggregatingMergeTree)에 초고속으로 적재합니다.
5. **시각화 및 알림 (Grafana & Dispatcher)**:
   - **Grafana**: ClickHouse에 적재된 실시간 메트릭을 대시보드로 시각화합니다.
   - **Dispatcher (Python)**: 매출 오류나 DLQ 스파이크 알림 이벤트를 감지하여 Discord로 실시간 웹훅(Webhook) 알림을 전송합니다.

### 📦 디렉터리 구조 (Directory Structure)
```text
-Kafka-Streaming-/
├── .env                # 프로젝트 전역 환경 변수 (Docker Compose 설정, 포트, Discord Webhook 등)
├── run.ps1             # 윈도우 환경용 자동화 실행 스크립트 (PowerShell)
├── Makefile            # Mac/Linux 환경용 자동화 실행 스크립트
├── docker-compose.yml  # 전체 파이프라인 서비스 컨테이너 정의
├── flink-job/          # [Java] Flink 스트리밍 프로세싱 애플리케이션 소스 코드
├── producer/           # [Python] 실시간 가상 이벤트 데이터 생성기
├── dispatcher/         # [Python] Discord 실시간 알림 봇 로직
├── clickhouse/         # ClickHouse 스키마 및 초기화 SQL 스크립트
├── grafana/            # Grafana 데이터소스 및 대시보드 프로비저닝 설정 파일
└── kafka/              # Kafka 토픽 자동 생성 초기화 쉘 스크립트
```

---

## 🚀 구동 방식 및 실행 가이드 (How to Run)

이 프로젝트는 Docker Desktop 환경에서 `docker compose`를 기반으로 모든 인프라를 자동으로 구축하고 실행하도록 설계되어 있습니다. Windows 사용자는 편의를 위해 제공되는 `run.ps1` 스크립트를 사용해 파이프라인을 제어할 수 있습니다.

### 필수 요구 사항 (Prerequisites)
- Docker Desktop 실행 중
- Windows PowerShell (또는 Linux/Mac의 경우 `make` 명령어)

### 1단계: 저장소 준비 및 환경 변수 설정
```powershell
# 환경변수 파일 복사 (필요 시 수정)
cp .env.example .env

# (선택) 알림 기능을 위해 .env 파일을 열고 DISCORD_WEBHOOK_URL 값을 채워넣습니다.
```

### 2단계: 파이프라인 전체 실행
Windows 환경에서는 루트 디렉터리에 포함된 `run.ps1` 스크립트를 사용하여 간편하게 조작할 수 있습니다.

```powershell
# 모든 도커 이미지 빌드 및 컨테이너 백그라운드 실행
.\run.ps1 up
```
*(최초 실행 시 의존성 다운로드 및 이미지 빌드에 약간의 시간이 소요될 수 있습니다. 대략 1~2분 후 파이프라인이 완전 기동됩니다.)*

### 3단계: 서비스 접속 및 모니터링
파이프라인이 구동되면 브라우저를 통해 각 서비스 UI에 접속할 수 있습니다. (`.env` 기본 포트 기준)

* **Kafka UI**: [http://localhost:8080](http://localhost:8080)
  - Kafka 브로커 상태, 생성된 토픽 현황, 실시간 데이터(Messages) 스트리밍 확인
* **Flink Dashboard**: [http://localhost:8081](http://localhost:8081)
  - 실행 중인 `streaming-e2e-demo` Job의 처리량, 백프레셔(Backpressure), 체크포인트(Checkpoint) 상태 확인
* **Grafana**: [http://localhost:3001](http://localhost:3001)
  - 초기 접속 계정: `admin` / `admin`
  - 연결된 ClickHouse 데이터 소스를 바탕으로 실시간 매출 및 이벤트 메트릭 대시보드 확인 가능

### 4단계: 동작 검증 (ClickHouse 쿼리 테스트)
스트리밍 파이프라인이 데이터를 정상적으로 처리하고 적재하고 있는지 CLI에서 아래 명령어로 즉각 확인할 수 있습니다.

```powershell
# 최근 1분 단위의 실시간 매출 및 집계 메트릭 확인
.\run.ps1 ch-metrics

# 최근 DLQ(버려진 데이터) 발생 건수 확인
.\run.ps1 ch-dlq
```

### 5단계: 시스템 종료 및 정리
```powershell
# 파이프라인 중지 (데이터 보존)
.\run.ps1 down

# 파이프라인 중지 및 마운트된 볼륨(데이터베이스 데이터) 삭제 초기화
.\run.ps1 clean
```

---

## ⚙️ 주요 핵심 작동 원리 (Under the Hood)

### Exactly-Once 시맨틱스 (정합성 보장)
* **Flink Checkpointing & Kafka Transactions**: Flink는 체크포인트(Checkpoint)를 주기적으로 생성하여 컴포넌트 간 상태를 백업합니다. Flink의 Kafka Sink는 트랜잭션 API를 사용하여 하나의 체크포인트 주기가 온전히 끝났을 때만 Kafka 브로커에 메시지를 커밋(Commit) 처리합니다. 이로써 분석 도중 시스템이 셧다운되더라도 데이터가 중복해서 적재되거나 유실되지 않습니다.

### Late Data (지연 도착 데이터) 및 DLQ 처리
* 실제 환경에서는 모바일 네트워크 지연 등으로 과거 시간의 데이터가 늦게 도착할 수 있습니다. 이 프로젝트는 **WatermarkStrategy**와 **Allowed Lateness** 설정을 두어 허용 범위 내의 지연 데이터는 기존 1분 윈도우를 다시 계산하여 업데이트(Upsert) 방식으로 Clickhouse에 반영시킵니다.
* 너무 오래되어 허용 수치를 벗어난 데이터나 JSON 파싱 에러가 발생한 데이터는 버리지 않고 **Side-Output 패턴**을 활용해 DLQ 토픽(`events.dlq.v1`)으로 분리시킴으로써, 추후 디버깅과 재처리를 완벽히 지원합니다.

---

## 🛠️ 기술 스택 (Tech Stack)

* **언어**: Java 11 (Flink), Python 3.9 (Producer/Dispatcher), SQL (ClickHouse)
* **메시지 브로커**: Apache Kafka 3.7.0 (KRaft)
* **스트림 프로세싱**: Apache Flink 1.18.1
* **OLAP / Data Warehouse**: ClickHouse 24.3
* **대시보드 / 모니터링**: Grafana 10.4, Kafka UI
* **인프라**: Docker, Docker Compose

---

> **추가 참고 자료**
> 더 깊은 기술적 배경이나 CI/CD 관련 지침을 확인하시려면 [DEVELOPMENT_GUIDE.md](./DEVELOPMENT_GUIDE.md)를 참고해 주시기 바랍니다.
