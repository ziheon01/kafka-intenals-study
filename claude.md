# Kafka Consumer Lag 시뮬레이션 프로젝트 가이드

## 프로젝트 개요
본 프로젝트는 Kafka의 아키텍처적 특성을 확인하고, 대규모 트래픽 폭주 시 발생하는 Consumer Lag(컨슈머 랙) 현상을 관측하기 위한 로컬 시뮬레이션 환경 구축을 목표로 한다. Zookeeper가 없는 최신 KRaft 모드의 단일 브로커를 띄우고, Node.js 기반의 Producer와 Consumer를 구현하여 의도적인 병목과 디스크 버퍼링 현상을 재현한다.

## 기술 스택
- 인프라: Docker, Docker Compose (Kafka: KRaft Mode, apache/kafka:latest 이미지 사용)
- 애플리케이션: Node.js (ES Module 방식 적용)
- 클라이언트 라이브러리: kafkajs

## 디렉토리 구조

```
kafka/
├── docker/
│   └── docker-compose.yml        # KRaft 모드 Kafka 단일 브로커
├── labs/
│   └── 01-consumer-lag/          # 실습 1: Consumer Lag 시뮬레이션
│       ├── producer.js
│       └── consumer.js
├── package.json
├── claude.md
└── .gitignore
```

## 핵심 구현 요건

### 1. 인프라 구성 (`docker/docker-compose.yml`)
- Zookeeper 의존성을 제거한 KRaft 모드의 Kafka 단일 노드 클러스터를 구성한다.
- 호스트 머신(Node.js 애플리케이션)에서 접근 가능하도록 9092 포트를 개방 및 매핑한다.

### 2. 프로젝트 초기화 (`package.json`)
- `"type": "module"` 속성을 추가하여 ES6 모듈 시스템을 활성화한다.
- `kafkajs` 패키지를 설치하여 의존성에 추가한다.

### 3. 부하 생성기 (`labs/01-consumer-lag/producer.js`)
- `test-topic`이라는 대상 토픽에 연결한다.
- 반복문을 통해 아주 짧은 시간 안에 10,000개의 더미 메시지(예: "Order #1", "Order #2" 등)를 쏟아내듯 전송한다.
- 전체 메시지 전송이 완료되는 데 걸린 총 소요 시간을 로그로 출력하여 처리량을 증명한다.

### 4. 지연된 소비자 (`labs/01-consumer-lag/consumer.js`)
- 동일한 `test-topic`을 구독하여 메시지를 수신한다.
- 처리 병목 현상을 시뮬레이션하기 위해, `eachMessage` 핸들러 내부 로직에 `setTimeout` 또는 Promise를 이용한 50ms~100ms의 인위적인 지연(Delay)을 삽입한다.
- 메시지를 처리할 때마다 현재 처리 중인 메시지의 값과 파티션 내부의 offset 지표를 로그로 출력하여, Producer 대비 현저히 느린 처리 속도를 시각화한다.

## 코드 및 로깅 컨벤션
- 비동기 흐름 제어는 `async/await` 패턴으로 통일한다.
- 불필요한 예외 처리 로직보다는 정상 경로(Happy Path)의 동작을 명확히 보여주는 데 집중한다.
- 터미널에 출력되는 로깅 메시지에는 이모지 사용을 엄격히 금지하며, 디버깅과 지표 확인에 용이한 건조하고 객관적인 텍스트 포맷을 유지한다.