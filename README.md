# Kafka Internals Study

KRaft 모드 단일 브로커 환경에서 Kafka의 핵심 특성인 디커플링, Consumer Lag, 파티션 스케일 아웃, 리밸런싱을 직접 재현하고 검증한 실습 레포지토리.

---

## 기술 스택

| 분류 | 내용 |
|---|---|
| 인프라 | Docker, Docker Compose |
| Kafka | apache/kafka:latest (KRaft 모드, Zookeeper 없음) |
| 애플리케이션 | Node.js (ES Module) |
| Kafka 클라이언트 | kafkajs |

---

## 디렉토리 구조

```
kafka/
├── docker/
│   └── docker-compose.yml          # KRaft 모드 Kafka 단일 브로커
├── labs/
│   ├── 01-consumer-lag/            # 실습 1: Consumer Lag 시뮬레이션
│   │   ├── producer.js
│   │   └── consumer.js
│   └── 02-partitions/              # 실습 2: 파티션 스케일 아웃 & 리밸런싱
│       ├── producer.js
│       └── consumer.js
├── package.json
└── claude.md
```

---

## 실행 방법

**인프라 시작**

```bash
docker compose -f docker/docker-compose.yml up -d
```

**Lab 01 실행 (터미널 2개)**

```bash
# 터미널 1 — Consumer 먼저 대기
node labs/01-consumer-lag/consumer.js

# 터미널 2 — Producer 실행
node labs/01-consumer-lag/producer.js
```

**Lab 02 실행 (터미널 4개)**

```bash
# 터미널 1, 2, 3 — Consumer 3개 먼저 대기
node labs/02-partitions/consumer.js

# 터미널 4 — Producer 실행
node labs/02-partitions/producer.js
```

---

## Lab 01: Consumer Lag 및 디커플링 시뮬레이션

### 가설

Kafka는 Producer와 Consumer를 완전히 분리(Decoupling)하기 때문에, Consumer가 느려도 Producer의 처리 속도에 영향을 주지 않는다.

### 구현

- **Producer**: `test-topic`에 10,000개의 메시지를 단일 배치로 전송
- **Consumer**: `eachMessage` 핸들러에 50~100ms의 인위적 딜레이를 삽입하여 병목 재현

### 검증 결과

| 지표 | 결과 |
|---|---|
| Producer 전송 시간 | 약 1초 (10,000개) |
| Consumer 처리 속도 | 메시지당 평균 80ms → 약 800초 소요 |
| Producer 영향 여부 | 없음 — Consumer 병목과 완전히 독립적으로 완료 |

```
Producer 속도  ████████████████████████  ~10,000 msg/s
Consumer 속도  █                          ~12 msg/s
```

**결론**: 처리되지 못한 수천 개의 메시지는 Consumer의 메모리가 아닌 Kafka 브로커의 디스크에 Consumer Lag 형태로 안전하게 버퍼링되었다. 이는 Kafka가 메시지 큐로서 Producer/Consumer 간 완전한 디커플링을 보장한다는 것을 증명한다.

---

## Lab 02: 파티션 스케일 아웃과 리밸런싱

### 가설

파티션 수를 늘리고 동일 Consumer Group 내 Consumer를 병렬로 투입하면 처리량이 선형적으로 증가하며, 노드 장애 시 자동으로 파티션이 재배분된다.

### 구현

- `test-topic` 파티션을 3개로 확장
- Consumer에 `groupId: 'order-processor-group'` 명시, `process.pid` 기반 Consumer ID 부여
- `GROUP_JOIN` 이벤트 핸들러로 리밸런싱 발생 시점과 파티션 재배분 결과를 실시간 로깅

### 시나리오 A: 병렬 처리 입증

Consumer 3개를 동시에 띄우면 각자 1개의 파티션을 1:1로 점유한다.

```
Consumer-PID-A  →  partition=0
Consumer-PID-B  →  partition=1
Consumer-PID-C  →  partition=2
```

| 지표 | Lab 01 (1개) | Lab 02 (3개) |
|---|---|---|
| 총 처리 시간 | 약 800초 | 약 270초 |
| 처리 속도 향상 | 기준 | 약 3배 |

**결론**: Consumer 수 = 파티션 수일 때 처리량이 정확히 선형 비례하여 증가함을 확인했다.

### 시나리오 B: 장애 복구 및 리밸런싱

Consumer 3개 중 1개를 강제 종료(`Ctrl+C`)하면, Heartbeat 유실을 감지한 브로커가 즉각 리밸런싱을 수행한다.

```
# 종료 전
Consumer-A  →  partition=0
Consumer-B  →  partition=1
Consumer-C  →  partition=2  ← 강제 종료

# 리밸런싱 후
Consumer-A  →  partition=0, 2   (파티션 2 흡수)
Consumer-B  →  partition=1
```

**결론**: 노드 장애 시 메시지 유실 없이 파티션이 생존 노드로 자동 재배분되어 처리가 이어졌다.

### 핵심 인사이트: RoundRobin vs Sticky Assigner

실습 중 죽은 노드의 파티션만 이동하는 것이 아니라, **살아남은 모든 노드의 파티션까지 전체적으로 재배분되는 현상**을 직접 관찰했다. 이는 kafkajs의 기본 프로토콜인 `RoundRobinAssigner`의 특성이다.

| Assigner | 동작 방식 | 특성 |
|---|---|---|
| RoundRobin (기본값) | 리밸런싱 시 전체 파티션을 재분배 | 일시적 Stop-the-World 발생 |
| Sticky | 기존 할당을 최대한 유지하고, 죽은 노드의 파티션만 이동 | 재처리 중단 시간 최소화 |

대규모 실무 환경에서는 리밸런싱으로 인한 전체 재할당이 처리 지연을 유발하므로, `StickyAssigner` 전략을 적극 고려해야 한다.
