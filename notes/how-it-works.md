# pg-logical-replication-lab은 주문 하나를 WAL에서 싱크까지 어떻게 옮기는가

PostgreSQL의 WAL(write-ahead log)을 논리 복제 슬롯으로 읽고, 바이너리 `pgoutput` 형식을 디코딩해서, 이벤트를 싱크 테이블에 기록하는 Rust CLI입니다. 이 프로그램이 보여 주려는 것은 한 가지 보장입니다. **전달은 최소 한 번(at-least-once), 효과는 사실상 한 번(effectively-once).**

이 문서의 LSN과 로그는 2026년 12월 14일에 실제로 실행한 `make crash-replay`에서 가져왔습니다(시각은 UTC).

## 목차

1. [파이프라인 한눈에 보기](#1-파이프라인-한눈에-보기)
2. [따라가 보기: 주문 하나, 단계별로](#2-따라가-보기-주문-하나-단계별로)
3. [파일 네 개, 역할 네 개](#3-파일-네-개-역할-네-개)
4. [setup은 배관을 한 번 만든다](#4-setup은-배관을-한-번-만든다)
5. [트랜잭션 하나가 전송될 때의 모습](#5-트랜잭션-하나가-전송될-때의-모습)
6. [consume 배치 하나, 호출 순서대로](#6-consume-배치-하나-호출-순서대로)
7. [진행 위치를 기억하는 곳은 둘, 읽는 곳은 하나](#7-진행-위치를-기억하는-곳은-둘-읽는-곳은-하나)
8. [재전송을 안전하게 만드는 다섯 가지 규칙](#8-재전송을-안전하게-만드는-다섯-가지-규칙)
9. [이것은 exactly-once 전달인가](#9-이것은-exactly-once-전달인가)
10. [검토 메모](#10-검토-메모)
11. [실제 실행: 두 번 전달되고 한 번 저장된 트랜잭션](#11-실제-실행-두-번-전달되고-한-번-저장된-트랜잭션)
12. [직접 실행해 보기](#12-직접-실행해-보기)

## 1. 파이프라인 한눈에 보기

![파이프라인 전체 구조](images/pipeline-overview.png)

`produce` 명령이 주문 행과 논리 메시지를 **한 트랜잭션**으로 기록하고, 둘 다 WAL에 들어갑니다. Rust 컨슈머는 슬롯을 peek하고, pgoutput을 디코딩하고, 싱크 행과 체크포인트를 한 트랜잭션으로 저장한 **다음에야** 슬롯을 전진시킵니다. 빨간 삼각형은 실행 전 슬롯의 위치입니다.

이 실습에서는 편의상 원본과 싱크가 같은 PostgreSQL 인스턴스에 있습니다. 실제 파이프라인이라면 싱크는 별도의 저장소나 브로커입니다.

## 2. 따라가 보기: 주문 하나, 단계별로

각 단계마다 파이프라인 그림에서 동작하는 부분을 초록색으로 표시하고, 무슨 일이 일어나는지와 실제 로그를 함께 적었습니다. 정상 실행은 6단계입니다. 크래시와 재전송 실행은 1~5단계가 같고, 싱크 커밋 직후에 갈라집니다.

### 정상 실행 (6단계)

#### 1단계. 프로듀서가 트랜잭션 하나를 기록한다

![1단계](images/step-1-produce.png)

`produce`는 트랜잭션을 열고 `source_orders`에 행을 INSERT한 뒤, 같은 트랜잭션 안에서 `pg_logical_emit_message(true, 'order-events', json)`을 호출합니다. COMMIT하면 둘 다 WAL에 들어가고, 실패하면 둘 다 들어가지 않습니다. 반환된 `message_lsn` `0/19FC438`은 메시지 레코드가 끝나는 위치이며, 커밋 레코드가 시작하는 위치와 정확히 같습니다. (`main.rs:217–252`)

```text
05:36:25.646 INFO [produce 41684] produced order and transactional WAL message order_id=d2264295-7422-4b85-920c-9abf05c84b01 message_lsn=0/19FC438
```

#### 2단계. 슬롯이 WAL을 붙잡고 있다

![2단계](images/step-2-slot-holds-wal.png)

복제 슬롯은 이 컨슈머의 책갈피입니다. 슬롯은 아직 새 트랜잭션(`0/19FBE68`에서 시작)보다 앞을 가리키므로, PostgreSQL은 슬롯이 지나갈 때까지 해당 WAL 바이트를 디스크에 보존합니다. 아직 아무것도 읽지 않았습니다.

(로그 없음: 아직 아무도 WAL을 읽지 않았습니다.)

#### 3단계. Peek: 소비하지 않고 읽는다

![3단계](images/step-3-peek.png)

`pg_logical_slot_peek_binary_changes(slot, NULL, 1000, proto_version 1, publication_names, messages true)`가 `(lsn, xid, bytea)` 행 5개를 돌려줍니다. peek는 슬롯을 움직이지 않습니다. 슬롯을 전진시키기 전까지는 같은 행이 계속 나옵니다. `last_lsn`은 Commit 행이며 `end_lsn` 위치로 보고됩니다. (`consumer.rs:49–78`)

```text
05:36:26.130 INFO [consume 41685] consumer started once=true crash_after_sink=true
05:36:26.162 INFO peeked WAL changes (slot not moved yet) rows=5 first_lsn=0/19FBE68 last_lsn=0/19FC468
```

#### 4단계. 각 행을 디코딩한다

![4단계](images/step-4-decode.png)

`pgoutput::decode`는 첫 바이트로 분기합니다.

| 첫 바이트 | 뜻 | 컨슈머의 처리 |
|---|---|---|
| `B` | Begin | xid 776을 기억 |
| `R` | Relation (테이블 스키마) | 무시 |
| `I` | Insert (행 변경) | 무시 |
| `M` | Message (prefix `order-events`) | JSON으로 파싱해 0번 이벤트로 버퍼에 보관 |
| `C` | Commit | 버퍼에 모인 이벤트를 싱크에 기록 |

Commit이 도착하기 전에는 아무것도 기록하지 않으므로, 싱크 쓰기는 항상 원본 트랜잭션 하나 전체를 담습니다. (`consumer.rs:98–171`, `pgoutput.rs:23`)

```text
05:36:26.162 DEBUG BEGIN xid=776 lsn=0/19FBE68
05:36:26.162 DEBUG ignored pgoutput message (row change/relation) lsn=0/19FBE68 tag=R
05:36:26.162 DEBUG ignored pgoutput message (row change/relation) lsn=0/19FBE68 tag=I
05:36:26.162 DEBUG MESSAGE buffered until COMMIT message_lsn=0/19FC438 payload={"customer_id":"customer-001","event_type":"order.created","order_id":"d2264295-7422-4b85-920c-9abf05c84b01","status":"created","total_cents":1000}
05:36:26.162 DEBUG COMMIT xid=Some(776) commit_lsn=0/19FC438 end_lsn=0/19FC468 events=1
```

#### 5단계. 이벤트와 체크포인트를 함께 저장한다

![5단계](images/step-5-persist.png)

싱크 트랜잭션 하나로 처리합니다. 버퍼의 각 이벤트를 키 `(orders_projection, 0/19FC438, 0)`로 `cdc_sink_events`에 `ON CONFLICT DO NOTHING`으로 INSERT하고, `cdc_checkpoints`를 `GREATEST`로 `end_lsn`까지 upsert한 뒤 COMMIT합니다. 둘 다 반영되거나 둘 다 반영되지 않습니다. 싱크 행의 `processed_at`은 05:36:26.205입니다. (`consumer.rs:184–260`)

```text
05:36:26.212 INFO sink transaction committed (events + checkpoint) commit_lsn=0/19FC438 inserted=1 duplicates=0 checkpoint=0/19FC468
```

#### 6단계. 슬롯을 전진시킨다

![6단계](images/step-6-advance-slot.png)

이제야 컨슈머가 `pg_replication_slot_advance(slot, end_lsn)`를 호출합니다. 해당 WAL은 재활용될 수 있고, 다음 peek는 이 커밋 이후부터 시작합니다. 루프는 다시 peek하며, 배치에 커밋이 하나도 없었을 때만 500ms 잠듭니다. (`consumer.rs:154, 262–271`. 아래 로그는 재전송 실행의 것이며, 이 단계에서는 정상 실행과 같습니다.)

```text
05:36:26.796 DEBUG slot advanced slot=orders_lab_slot to=0/19FC468
05:36:26.796 INFO transaction durable; slot advanced commit_lsn=0/19FC438 end_lsn=0/19FC468 events=1
```

### 크래시와 재전송 (10단계)

1~5단계는 위의 정상 실행과 같습니다(그림과 로그도 같음). 다른 점은 컨슈머를 `--crash-after-sink` 옵션으로 시작했다는 것뿐입니다. 두 실행은 여기서 갈라집니다.

#### 6단계. 틈새에서 크래시

![크래시 6단계](images/crash-6-crash-in-gap.png)

`--crash-after-sink`를 주면 싱크 커밋 직후, 같은 밀리초 안에 `std::process::exit(86)`을 호출합니다. 싱크와 체크포인트는 "완료"라고 말하지만 슬롯은 여전히 "미완료"라고 말합니다. **이 구간이 이 설계 전체가 다루는 대상입니다.** (`consumer.rs:146–152`)

```text
05:36:26.212 WARN simulating crash after durable sink commit and before slot advancement commit_lsn=0/19FC438
consumer crashed after sink commit; restarting without crash injection
```

#### 7단계. 재시작: 같은 행이 다시 온다

![크래시 7단계](images/crash-7-replay-peek.png)

새 `consume` 프로세스(pid 41692)가 움직이지 않은 슬롯 위치에서 peek하여 똑같은 5개 행을 받습니다. xid 776, `commit_lsn`, 이벤트 순서가 모두 같습니다. 이것이 at-least-once 전달입니다.

```text
05:36:26.714 INFO [consume 41692] consumer started once=true crash_after_sink=false
05:36:26.726 INFO peeked WAL changes (slot not moved yet) rows=5 first_lsn=0/19FBE68 last_lsn=0/19FC468
```

#### 8단계. 다시 디코딩

![크래시 8단계](images/crash-8-decode-again.png)

같은 5개 행은 같은 Begin, Message, Commit으로 디코딩되므로, 버퍼의 이벤트도 같은 인덱스 0을 받습니다.

```text
05:36:26.726 DEBUG BEGIN xid=776 lsn=0/19FBE68
05:36:26.726 DEBUG COMMIT xid=Some(776) commit_lsn=0/19FC438 end_lsn=0/19FC468 events=1
```

#### 9단계. 재전송은 무해하다

(그림은 정상 실행 5단계와 같습니다.)

키 `(orders_projection, 0/19FC438, 0)`가 같으므로 INSERT는 `ON CONFLICT DO NOTHING`에 걸려 `inserted=0, duplicates=1`이 됩니다. 싱크 행의 `processed_at`은 크래시한 실행이 남긴 05:36:26.205 그대로입니다. 체크포인트 upsert는 다시 실행되지만(`updated_at` 05:36:26.771), `GREATEST` 덕분에 값은 `0/19FC468`로 유지됩니다. (`consumer.rs:197–235`)

```text
05:36:26.776 WARN REPLAY detected: sink rows already exist; ON CONFLICT DO NOTHING skipped them commit_lsn=0/19FC438 duplicates=1
05:36:26.781 INFO sink transaction committed (events + checkpoint) commit_lsn=0/19FC438 inserted=0 duplicates=1 checkpoint=0/19FC468
```

#### 10단계. 마침내 슬롯 전진

(그림은 정상 실행 6단계와 같습니다.)

이제야 컨슈머가 `pg_replication_slot_advance(slot, end_lsn)`를 호출합니다. 슬롯과 체크포인트가 일치하게 됩니다. `crash-replay.sh`가 중복 키를 찾아보고, 없음을 확인한 뒤 PASS를 출력합니다. (`consumer.rs:154, 262–271`)

```text
05:36:26.796 DEBUG slot advanced slot=orders_lab_slot to=0/19FC468
05:36:26.796 INFO transaction durable; slot advanced commit_lsn=0/19FC438 end_lsn=0/19FC468 events=1
PASS: replay occurred without duplicate sink effects
```

## 3. 파일 네 개, 역할 네 개

크레이트는 Rust 약 820줄입니다. `main.rs`는 CLI이자 원본 쪽을 맡고, `consumer.rs`는 싱크 쪽을 맡으며, `pgoutput.rs`는 I/O가 없는 순수 바이트 파서입니다.

| 파일 | 크기와 성격 | 하는 일 |
|---|---|---|
| `src/main.rs` | 304줄 · clap CLI + tracing | `setup \| produce \| consume \| inspect`를 파싱하고, 로깅(터미널과 선택적 `LOG_FILE`)을 설정하고, 연결 5개짜리 sqlx 풀을 엽니다. `setup`, `produce`, `inspect`는 여기서 직접 구현합니다. |
| `src/config.rs` | 60줄 · 환경 변수 | `DATABASE_URL`, `SLOT_NAME`, `PUBLICATION_NAME`, `CONSUMER_NAME`, `POLL_INTERVAL_MS`(500), `PEEK_BATCH_SIZE`(1000)를 읽습니다. 슬롯과 퍼블리케이션 이름은 SQL에 그대로 붙여 넣으므로 `[a-z_][a-z0-9_]*` 형식인지 검사합니다. |
| `src/consumer.rs` | 271줄 · 루프 | `run`은 Ctrl-C까지 배치를 반복합니다. `consume_batch`는 peek, 디코딩, 트랜잭션별 이벤트 버퍼링을 합니다. `persist_transaction`은 싱크 행과 체크포인트를 원자적으로 기록합니다. `advance_slot`은 확인 응답(ack)을 보냅니다. |
| `src/pgoutput.rs` | 182줄 · 바이너리 디코더 | 작은 빅엔디언 `Cursor`로 bytea 행 하나를 `Begin`, `Commit`, `Logical`, `Other` 중 하나로 바꿉니다. 잘린 바이트나 남는 바이트가 있으면 거부합니다. 단위 테스트 3개가 있습니다. |

## 4. setup은 배관을 한 번 만든다

`docker-compose.yml`은 PostgreSQL 17을 `wal_level=logical`로 띄웁니다. 이 설정이 있어야 WAL에 디코딩할 수 있을 만큼의 정보가 실립니다. 그다음 `cargo run -- setup`(`main.rs:138`)이 객체 5개를 만듭니다. 모두 여러 번 실행해도 안전합니다.

| 객체 | 종류 | 흐름에서의 역할 |
|---|---|---|
| `source_orders` | 테이블 | 프로듀서가 쓰는 업무 데이터. 이 테이블의 행 변경도 컨슈머에 도착하지만 무시됩니다. |
| `orders_lab_publication` | 퍼블리케이션 | pgoutput이 요구합니다(`publication_names`). `source_orders`를 포함하므로 Relation과 Insert 메시지가 나타납니다. |
| `orders_lab_slot` | 논리 슬롯, 플러그인 `pgoutput` | WAL에서 컨슈머의 책갈피. 슬롯이 전진할 때까지 PostgreSQL은 그 뒤의 WAL을 모두 보존합니다. |
| `cdc_sink_events` | 테이블 | 싱크. 기본 키 `(consumer_name, commit_lsn, event_index)`가 멱등성 키입니다. |
| `cdc_checkpoints` | 테이블 | 컨슈머당 한 행. 싱크에 마지막으로 커밋한 `end_lsn`. |

## 5. 트랜잭션 하나가 전송될 때의 모습

주문 하나마다 슬롯은 행 5개를 돌려줍니다: Begin, Relation(테이블 스키마), Insert, Message, Commit. 디코더는 아래 세 가지만 읽고, R과 I는 `Message::Other`가 됩니다. 정수는 모두 빅엔디언입니다.

![pgoutput 메시지 형식](images/wire-format.png)

각 칸은 필드이며, 너비는 바이트 크기에 비례합니다(JSON 내용은 가변 길이). 굵은 필드가 컨슈머가 사용하는 값입니다: xid, 메시지, 그리고 커밋 LSN 두 개.

## 6. consume 배치 하나, 호출 순서대로

컨슈머가 실행하는 SQL 호출을 순서대로 나타냈습니다. 원본 트랜잭션마다 싱크 트랜잭션 하나와 슬롯 전진 한 번이 따로 있으므로, 크래시 구간도 커밋마다 반복됩니다.

![consume 배치의 호출 순서](images/consume-sequence.png)

배치에 커밋이 하나도 없으면 루프는 `POLL_INTERVAL_MS`만큼 잠든 뒤 다시 peek하고, 그렇지 않으면 곧바로 다시 peek합니다. `--once`를 주면 배치 하나를 처리하고 종료합니다.

## 7. 진행 위치를 기억하는 곳은 둘, 읽는 곳은 하나

LSN(log sequence number)은 WAL 안의 바이트 위치이며, `상위/하위` 16진수로 표기합니다(`format_lsn`, `pgoutput.rs:65`). Commit 메시지에는 LSN이 두 개 들어 있습니다. `commit_lsn`은 커밋 레코드가 시작하는 위치이고, `end_lsn`은 그 바로 다음 위치입니다.

실제 실행에서 주문의 트랜잭션은 `0/19FBE68`에서 시작했고, 메시지와 커밋 레코드는 `0/19FC438`에서 만났으며(`message_lsn = commit_lsn`. `emit_message`가 자기 레코드의 끝 위치를 반환하기 때문), 커밋은 `0/19FC468`에서 끝났습니다. peek는 Commit 행을 `end_lsn` 위치로, B·R·I는 모두 첫 변경의 위치로 보고합니다.

- `commit_lsn`은 **트랜잭션을 식별**하므로 싱크 키에 들어갑니다.
- `end_lsn`은 **"다음에 읽을 바이트"**이므로 체크포인트 값이자 슬롯 전진의 목표입니다. `end_lsn`까지 전진한다는 것은 "이 트랜잭션 전체를 소비했다"는 뜻입니다.

| 책갈피 | 기록 시점 | 읽는 주체 |
|---|---|---|
| 슬롯의 `confirmed_flush_lsn` | 싱크 커밋 이후 `pg_replication_slot_advance` | PostgreSQL. 다음 peek의 시작 위치와 재활용 가능한 WAL을 결정합니다. |
| `cdc_checkpoints.confirmed_lsn` | 이벤트와 같은 싱크 트랜잭션. 뒤로 가지 않음(`GREATEST`) | `inspect`뿐입니다. 컨슈머는 재개할 때 이 값을 읽지 않습니다. |

## 8. 재전송을 안전하게 만드는 다섯 가지 규칙

1. **주문 없는 이벤트는 없다.** `pg_logical_emit_message(true, …)`는 트랜잭션에 속합니다. 프로듀서의 트랜잭션이 롤백되면 행과 이벤트가 함께 사라집니다. (`main.rs:244`)
2. **확인 응답은 했는데 효과가 없는 경우는 없다.** 슬롯은 싱크 트랜잭션이 커밋된 뒤에만 전진합니다(`consumer.rs:143`, 그다음 `:154`). 그 사이의 크래시는 재전송을 일으킬 뿐, 유실을 일으키지 않습니다.
3. **재전송은 무해하다.** 싱크 키 `(consumer_name, commit_lsn, event_index)`는 재전송 때마다 같고, `ON CONFLICT DO NOTHING`이 두 번째 INSERT를 아무 일도 하지 않게 만듭니다. (`consumer.rs:210`)
4. **체크포인트는 확인 응답과 같은 값이다.** 체크포인트에는 `end_lsn`을 저장하며, 이는 이후 슬롯 전진에 넘기는 값과 정확히 같습니다.
5. **체크포인트는 뒤로 가지 않는다.** upsert가 `GREATEST(old, new)`를 취합니다. (`consumer.rs:242`)

## 9. 이것은 exactly-once 전달인가

아닙니다. **정확히 한 번 일어나는 것은 전달이 아니라 효과입니다.** "at-least-once 전달, effectively-once 효과"는 각 이벤트가 한 번만 전달된다는 뜻이 아닙니다. 두 가지를 구분해서 말하는 것입니다.

| 전달: 최소 한 번 | 싱크에서의 효과: 정확히 한 번 |
|---|---|
| PostgreSQL은 같은 트랜잭션을 컨슈머에게 두 번 이상 넘겨줄 수 있고, 실제 실행이 이를 보여 줍니다. xid 776은 두 번 전달되었습니다(프로세스 41685, 그다음 41692). 설계는 이를 막지 않습니다. 오히려 "싱크에 먼저 쓰고 슬롯 확인 응답은 나중에"라는 순서 때문에, 두 단계 사이의 크래시는 반드시 재전송을 일으킵니다. | 두 번째 전달은 아무것도 바꾸지 않습니다. 싱크 키 `(consumer_name, commit_lsn, event_index)`가 두 번 모두 같고, `ON CONFLICT DO NOTHING`이 두 번째 INSERT를 무효로 만들기 때문입니다. `cdc_sink_events`를 읽는 쪽에서는 각 이벤트가 한 번만 보입니다. |

이 조합, 즉 at-least-once 전달에 멱등(또는 트랜잭션) 싱크를 더한 것이 Kafka나 Flink 같은 시스템이 "exactly-once semantics"라고 부르는 것입니다. 엄밀하게 말하려는 사람들은 "effectively-once" 또는 "exactly-once processing"이라고 부릅니다. 장애가 날 수 있는 네트워크에서 exactly-once **전달**은 일반적으로 불가능합니다. 받는 쪽은 자신의 확인 응답이 도착했는지 확신할 수 없으므로, 보내는 쪽은 다시 보내거나(at-least-once) 포기해야(at-most-once) 합니다.

### 이 실습에서 보장이 끝나는 지점

- **싱크 트랜잭션 안의 쓰기만 보호됩니다.** 컨슈머가 이벤트를 처리하면서 이메일을 보내거나 HTTP API를 호출하거나 Kafka에 발행한다면, 재전송 때 그 일은 두 번 일어납니다. 보장은 중복 제거 INSERT와 같은 DB 트랜잭션으로 커밋되는 것에만 미칩니다.
- **처리는 두 번 실행되고, 결과만 같습니다.** 재전송에서 디코딩도 다시 실행되었고 체크포인트 upsert도 다시 실행되었습니다(`updated_at`이 05:36:26.205에서 05:36:26.771로 바뀜). 무해했던 이유는 각 문장이 멱등이기 때문입니다. `UPDATE counters SET n = n + 1` 같은 멱등이 아닌 문장이었다면 두 번 셌을 것입니다.
- **중복 제거는 키가 그대로일 때만 동작합니다.** `CONSUMER_NAME`을 바꾸면 기존 행과 키가 맞지 않아 같은 이벤트가 다시 들어갑니다. 슬롯을 삭제했다가 다시 만들면 그 사이에 기록된 이벤트는 유실되므로, at-least-once조차 아니게 됩니다([검토 메모](#10-검토-메모)의 "체크포인트 테이블은 기록일 뿐" 참고).
- **중복 제거는 기본 키 하나에만 의존합니다.** 또 다른 흔한 방식은 싱크에 저장한 오프셋에서 재개하는 것입니다. 이 실습은 그런 오프셋(체크포인트)을 이벤트와 원자적으로 기록하지만, 시작할 때 다시 읽지는 않습니다. 성숙한 시스템은 둘을 함께 씁니다. 싱크 자신의 오프셋에서 재개하고, 멱등성 키는 안전망으로 둡니다.

요약하면, 이 파이프라인은 `cdc_sink_events`에서 exactly-once **효과**를 제공하지만 exactly-once **전달**을 제공하지는 않습니다. "at-least-once 전달, effectively-once 효과"가 정확히 그 뜻입니다.

## 10. 검토 메모

핵심 설계는 타당하고, 크래시 테스트가 주된 주장을 증명합니다. 아래는 이 코드를 확장하기 전에 알아 둘 점입니다.

**README의 주장이 부정확함: peek 배치는 트랜잭션 중간에서 끝나지 않는다**

README는 `PEEK_BATCH_SIZE`보다 큰 트랜잭션은 "커밋되지 않은 채 남는다"고 설명합니다. 그러나 PostgreSQL 문서에 따르면 peek/get 함수의 `upto_nchanges` 한도는 트랜잭션 하나의 커밋 전체를 추가한 뒤에만 검사됩니다. 따라서 배치는 한도보다 많은 행을 돌려줄 수 있고, 항상 커밋에서 끝납니다. `consumer.rs:174`의 경고는 사실상 도달할 수 없습니다. 거대한 트랜잭션의 실제 위험은 컨슈머가 멈추는 것이 아니라 메모리입니다.

**체크포인트 테이블은 기록일 뿐, 재개 지점이 아니다**

컨슈머는 `cdc_checkpoints`를 읽지 않습니다. 어디서 재개할지는 슬롯만이 결정합니다. 슬롯이 존재하는 동안은 문제없지만, 슬롯을 삭제했다가 다시 만들면 체크포인트는 도움이 되지 않고 그 사이에 기록된 이벤트는 유실됩니다. 운영용이라면 시작할 때 둘을 비교해야 합니다.

**배치 도중의 Ctrl-C는 모의 크래시와 같게 동작한다**

`tokio::select!`는 Ctrl-C가 오면 배치 future를 버립니다. 그 시점이 싱크 커밋과 슬롯 전진 사이라면 다음 실행이 재전송을 받을 뿐이고, 규칙 3이 이를 흡수합니다.

**`event_index`는 재전송에서도 같다**

보관하는 이벤트(트랜잭션에 속하고 prefix가 `order-events`인 것)만 세고, 같은 WAL은 항상 같은 순서로 디코딩되므로 키가 정확히 반복됩니다.

**메시지는 퍼블리케이션과 무관하다**

`messages=true`이면 pgoutput은 퍼블리케이션에 어떤 테이블이 있든 논리 메시지를 보냅니다. 퍼블리케이션은 pgoutput이 요구하기 때문에 있는 것이고, `source_orders`를 포함시킨 결과는 디코더가 버리는 R과 I 행이 추가되는 것뿐입니다.

**실습 규모에 맞춘 선택**

`START_REPLICATION` 대신 SQL peek 폴링, 원본 커밋당 왕복 두 번, 프로토콜 v1(진행 중 트랜잭션의 스트리밍 없음)은 README도 인정하는 의도적인 단순화입니다. `--crash-after-sink` 옵션은 이벤트가 있는 트랜잭션에서만 발동합니다.

## 11. 실제 실행: 두 번 전달되고 한 번 저장된 트랜잭션

`LOG_FILE=logs/crash-replay-run.log RUST_LOG=pg_logical_replication_lab=debug make crash-replay`의 출력에서 중요한 줄만 추렸습니다. 컨슈머 프로세스 두 개가 같은 xid 776을 보고, 첫 번째만 INSERT합니다.

```text
05:36:25.646  INFO [produce 41684] produced order ... message_lsn=0/19FC438
05:36:26.162  INFO [consume 41685] peeked WAL changes rows=5 first_lsn=0/19FBE68 last_lsn=0/19FC468
05:36:26.162 DEBUG [consume 41685] BEGIN xid=776 lsn=0/19FBE68
05:36:26.162 DEBUG [consume 41685] COMMIT commit_lsn=0/19FC438 end_lsn=0/19FC468 events=1
05:36:26.212  INFO [consume 41685] sink tx committed inserted=1 duplicates=0 checkpoint=0/19FC468
05:36:26.212  WARN [consume 41685] simulating crash after durable sink commit ...
05:36:26.726  INFO [consume 41692] peeked WAL changes rows=5 first_lsn=0/19FBE68 last_lsn=0/19FC468
05:36:26.726 DEBUG [consume 41692] BEGIN xid=776 lsn=0/19FBE68
05:36:26.776  WARN [consume 41692] REPLAY detected: ... ON CONFLICT DO NOTHING skipped them duplicates=1
05:36:26.781  INFO [consume 41692] sink tx committed inserted=0 duplicates=1 checkpoint=0/19FC468
05:36:26.796  INFO [consume 41692] transaction durable; slot advanced end_lsn=0/19FC468
PASS: replay occurred without duplicate sink effects
```

| 실행 후의 증거 | 값 | 증명하는 것 |
|---|---|---|
| 커밋 `0/19FC438`의 `cdc_sink_events` 행 | 1개, `processed_at` 05:36:26.205 | 남아 있는 행은 크래시한 실행이 쓴 것이고, 재전송은 아무것도 추가하지 않았습니다. |
| `cdc_checkpoints` | `0/19FC468`, `updated_at` 05:36:26.771 | 재전송이 upsert를 다시 실행했지만 `GREATEST`가 같은 LSN을 유지했습니다. |
| 슬롯 `confirmed_flush_lsn` | `0/19FC468` | 슬롯과 체크포인트가 같은 `end_lsn`에서 끝납니다. |
| `source_orders` / `sink_events` | 9 / 9 | 주문 하나당 싱크 이벤트 하나. 이전 실행의 8건 포함. |

전체 로그는 [`logs/crash-replay-run.log`](../logs/crash-replay-run.log)에 있습니다.

## 12. 직접 실행해 보기

정상 경로:

```bash
docker compose up -d --wait
cargo run -- setup
cargo run -- produce --count 3
RUST_LOG=pg_logical_replication_lab=debug cargo run -- consume --once
cargo run -- inspect
```

크래시와 재전송 증명:

```bash
LOG_FILE=logs/lab.log RUST_LOG=pg_logical_replication_lab=debug make crash-replay
grep -E 'REPLAY|crash|slot advanced' logs/lab.log
```

`RUST_LOG=…=debug`는 디코딩된 BEGIN, MESSAGE, COMMIT을 모두 출력하고, `trace`는 각 원시 행의 태그와 크기까지 출력합니다. `make reset`은 `./pgdata`를 지워 깨끗한 상태에서 다시 시작하게 합니다.
