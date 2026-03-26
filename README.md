# Stocktake Import Job Worker - Visual Presentation

---

## Slide 1: Problem Statement

### 4 vấn đề hiện tại

- **No progress tracking** — Kafka async, FE không biết tiến độ
- **Manual reload** — nhận 200 OK nhưng Kafka vẫn chạy background
- **Logic sai chỗ** — `sync-inventory` xử lý nghiệp vụ `stock-take-service`, gọi gRPC ngược lại → vòng lặp không cần thiết
- **Bug timing** — `pushUpdateStatus(pending)` gọi sau page 1 trong khi còn `maxPage-1` trang chưa xử lý

---

## Slide 2: Vấn đề hiện tại — Flow lỗi

```mermaid
flowchart LR
    FE["Frontend"] -->|"POST import"| STS["stock-take-service"]
    STS -->|"publish"| Kafka["Kafka"]
    STS -->|"200 OK ← FE không biết tiến độ"| FE
    Kafka -->|"consume"| SI["sync-inventory\n(ecom)"]
    SI -->|"gRPC call ngược về!"| STS
    SI -->|"pushUpdateStatus(pending)\nsau page 1 → BUG!"| STS

    style SI fill:#ff6b6b,color:#fff
    style Kafka fill:#ffa500,color:#fff
```

**Vấn đề:** Logic nghiệp vụ nằm ở `sync-inventory` nhưng lại gọi ngược về `stock-take-service`

---

## Slide 3: Giải pháp — Architecture Overview

```mermaid
graph TB
    subgraph "stock-take-service"
        SERVE["cmd/serve.go\nREST/gRPC server"]
        MESSENGER["cmd/messenger.go\nKafka consumer"]
        WORKER["cmd/worker.go\nNEW: serve worker"]
        REPO["stock_take_import_job/\nrepository.go"]
        SVC["stock_take_import_job/\nservice.go"]
        MIG["migration/\n20250326000000.go"]
    end

    subgraph "External Services"
        CATALOG["Catalog gRPC\n(categories/variants)"]
        WAREHOUSE["Warehouse gRPC\n(warehouse items)"]
        DB["MySQL DB\nstock_take_import_jobs"]
    end

    WORKER --> SVC
    SVC --> REPO
    REPO --> DB
    SVC --> CATALOG
    SVC --> WAREHOUSE

    style WORKER fill:#4CAF50,color:#fff
    style REPO fill:#4CAF50,color:#fff
    style SVC fill:#4CAF50,color:#fff
    style MIG fill:#4CAF50,color:#fff
```

---

## Slide 4: Request Flow — POST Import

```mermaid
sequenceDiagram
    participant FE as Frontend
    participant SERVE as serve (REST)
    participant DB as MySQL
    participant Kafka as Kafka Topic

    FE->>SERVE: POST /stock-takes/{id}/import
    Note over SERVE: type: "category" | "csv"

    SERVE->>DB: SELECT active jobs (lock check)
    alt Active job exists
        DB-->>SERVE: found
        SERVE-->>FE: 409 Conflict
    else No active job
        DB-->>SERVE: not found
        SERVE->>DB: INSERT job (status=pending)
        SERVE->>Kafka: PUBLISH stock_take_import_topic
        SERVE-->>FE: {job_id, status: "pending"}
    end
```

---

## Slide 5: Worker Flow — Two-Pass (Category)

```mermaid
sequenceDiagram
    participant Kafka as Kafka Topic
    participant WORKER as Worker
    participant DB as MySQL
    participant CATALOG as Catalog gRPC
    participant WH as Warehouse gRPC

    Kafka->>WORKER: CONSUME event
    WORKER->>DB: UPDATE job (status=processing, started_at=now)

    Note over WORKER,CATALOG: PASS 1 — COUNT (type=category)
    loop per category page
        WORKER->>CATALOG: paginate categories
        loop per product
            WORKER->>CATALOG: paginate variants → đếm total
        end
    end
    WORKER->>DB: UPDATE job SET total_count = N

    Note over WORKER,WH: PASS 2 — PROCESS
    loop per category page
        WORKER->>CATALOG: paginate categories
        loop per variant
            WORKER->>WH: GET warehouse_item
            alt found + not duplicate
                WORKER->>DB: INSERT stock_take_items
                WORKER->>DB: success_count + 1
            else found + duplicate OR not found
                WORKER->>DB: skip_count + 1
            end
        end
    end

    WORKER->>DB: UPDATE job (status=completed)
    WORKER->>DB: UPDATE stock_takes (status=pending)
```

> **CSV:** parse → count rows → `total_count` → process (single-pass)

---

## Slide 6: FE Polling Flow

```mermaid
sequenceDiagram
    participant FE as Frontend
    participant SERVE as serve (REST)
    participant DB as MySQL

    loop Every 3 seconds
        FE->>SERVE: GET /stock-takes/{id}/import-jobs/active
        SERVE->>DB: SELECT active job
        DB-->>SERVE: "{status, total_count, success_count, skip_count, error_count}"
        SERVE-->>FE: job progress data

        alt total_count == 0
            FE->>FE: "Đang tính tổng sản phẩm..."
        else total_count > 0
            FE->>FE: "367/1500 (24%) ✓320 thêm | ⊘45 bỏ qua | ✕2 lỗi"
        end

        alt status = completed
            FE->>FE: Stop polling → Refresh items list
        end
    end
```

---

## Slide 7: Database Schema

```mermaid
erDiagram
    stock_takes ||--o{ stock_take_import_jobs : "has"

    stock_take_import_jobs {
        VARCHAR id PK
        VARCHAR stock_take_id FK
        ENUM type "category | csv"
        ENUM status "pending | processing | completed | failed"
        JSON payload "categories[] hoac csv_url"
        INT total_count "pre-calculated tong variants"
        INT success_count
        INT skip_count "duplicate + no_warehouse_item"
        INT error_count
        TEXT error_message
        VARCHAR created_by
        VARCHAR created_by_name
        TIMESTAMP started_at
        TIMESTAMP completed_at
        TIMESTAMP created_at
    }

    stock_takes {
        VARCHAR id PK
        ENUM status
    }
```

---

## Slide 8: Lock Mechanism — 1 Active Job per Stocktake

```mermaid
flowchart TD
    START["POST /import request"] --> LOCK["SELECT active jobs\nWHERE status IN\n('pending','processing')"]
    LOCK --> CHECK{Active job\nexists?}
    CHECK -->|Yes| CONFLICT["Return 409 Conflict\n'Import already in progress'"]
    CHECK -->|No| INSERT["INSERT job\nstatus=pending, total_count=0"]
    INSERT --> PUBLISH["PUBLISH to Kafka"]
    PUBLISH --> RETURN["Return {job_id, status: pending}"]

    style CONFLICT fill:#ff6b6b,color:#fff
    style RETURN fill:#4CAF50,color:#fff
```

**Atomic counters không cần Redis:**
```sql
UPDATE stock_take_import_jobs SET total_count  = N           WHERE id = ?  -- sau pass 1
UPDATE stock_take_import_jobs SET success_count = success_count + 1 WHERE id = ?
UPDATE stock_take_import_jobs SET skip_count    = skip_count    + 1 WHERE id = ?
UPDATE stock_take_import_jobs SET error_count   = error_count   + 1 WHERE id = ?
```

---

## Slide 9: Kubernetes Deployment

```mermaid
graph LR
    subgraph "Same Docker Image"
        IMG["stock-take-service\n(binary)"]
    end

    subgraph "Deployment: serve"
        SERVE_CMD["command:\n./stock-take-service serve"]
        SERVE_POD["Pod: REST/gRPC\nserver"]
    end

    subgraph "Deployment: worker (NEW)"
        WORKER_CMD["command:\n./stock-take-service serve worker"]
        WORKER_POD["Pod: Kafka consumer\n+ job processor"]
    end

    IMG --> SERVE_CMD --> SERVE_POD
    IMG --> WORKER_CMD --> WORKER_POD

    style WORKER_CMD fill:#4CAF50,color:#fff
    style WORKER_POD fill:#4CAF50,color:#fff
```

---

## Slide 10: Summary & Unresolved Questions

### Key Benefits
- **Progress tracking** — FE poll mỗi 3s, progress bar X/total với %
- **Two-pass counting** — Pass 1 đếm `total_count` → FE biết tổng ngay từ đầu
- **Logic đúng chỗ** — `stock-take-service` tự xử lý, không cần gRPC ngược
- **Lock mechanism** — 1 active job per stocktake, tránh race condition
- **skip_count** — gộp duplicate + no_warehouse_item vào 1 cột
- **Atomic counters** — MySQL native, không cần Redis
- **Same image, different command** — k8s deployment đơn giản

### Unresolved Questions
1. **Cleanup timing** — Sau bao lâu xóa hẳn deprecated handlers trong `sync-inventory`?
2. **WebSocket vs Polling** — Polling 3s đủ dùng (YAGNI), nhưng WebSocket realtime hơn?
