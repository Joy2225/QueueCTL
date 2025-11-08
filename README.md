# QueueCTL - CLI-Based Background Job Queue System

A production-grade job queue system with worker processes, automatic retries with exponential backoff, and Dead Letter Queue (DLQ) for permanently failed jobs.

![Python](https://img.shields.io/badge/Python-3.8+-blue.svg)
![License](https://img.shields.io/badge/License-MIT-green.svg)

---

## Demo Video

**[View CLI Demo Video](https://drive.google.com/file/d/1RjrEgI63UjeAbkFNtsCi8NU5FJDeVu5B/view?usp=sharing)**

## Table of Contents

- [Features](#features)
- [Setup Instructions](#setup-instructions)
- [Usage Examples](#usage-examples)
- [Architecture Overview](#architecture-overview)
- [Job Lifecycle](#job-lifecycle)
- [Configuration](#configuration)
- [Testing Instructions](#testing-instructions)
- [Assumptions & Trade-offs](#assumptions--trade-offs)
- [Bonus Features Implemented](#bonus-features-implemented)

---

## Features

### Core Features
- **Enqueue Jobs** - Add background jobs to persistent queue
- **Multiple Workers** - Run concurrent worker processes
- **Retry Mechanism** - Automatic retries with exponential backoff
- **Dead Letter Queue (DLQ)** - Track permanently failed jobs
- **Persistent Storage** - SQLite database survives restarts
- **Worker Management** - Start/stop workers gracefully
- **Job States** - Pending, processing, completed, failed, dead
- **Configuration** - Manage retry and backoff settings
- **Race-Safe** - Atomic job locking prevents duplicate execution
- **Clean CLI** - User-friendly commands with help text

### Bonus Features Implemented
- **Job Timeout Handling** - Configurable per-job timeout (default: 20s)
- **Priority Queues** - Jobs with priority 1-10 (higher = more urgent)
- **Job Output Logging** - Captures stdout from job execution
- **Anti-Starvation** - Age-based priority boost for old jobs

---

## Setup Instructions

### Prerequisites
- Python 3.8 or higher
- pip (Python package manager)

### Installation

1. **Clone the repository**
   ```bash
   git clone https://github.com/Joy2225/QueueCTL.git
   cd QueueCTL
   ```

2. **Install dependencies**
   ```bash
   pip install -r requirements.txt
   ```

3. **Verify installation**
   ```bash
   python queuectl.py --version
   ```
   Expected output: `queuectl, version 1.0.0`

4. **View available commands**
   ```bash
   python queuectl.py --help
   ```

---

## Usage Examples

### 1. Enqueue Jobs

Add a simple job:
```bash
python queuectl.py enqueue '{"id":"job1","command":"echo Hello World"}'
```

Add a job with custom configuration:
```bash
python queuectl.py enqueue '{"id":"job2","command":"sleep 30","timeout":60,"priority":8,"max_retries":5}'
```

**Expected Output:**
```
Job 'job1' enqueued successfully
```

### 2. Start Workers

Start a single worker:
```bash
python queuectl.py worker start
```

Start multiple workers:
```bash
python queuectl.py worker start --count 3
```



### 3. Check Status

View system status:
```bash
python queuectl.py status
```

**Expected Output:**
```
==================================================
  QueueCTL Status
==================================================

Total Jobs:          15

Jobs by State:
  Pending:           3
  Processing:        2
  Completed:         8
  Failed:            1
  Dead (DLQ):        1

Workers:
  Active Processes:  3
  Currently Working: 2 jobs
==================================================
```

### 4. List Jobs

List all jobs:
```bash
python queuectl.py list
```

List jobs by state:
```bash
python queuectl.py list --state pending
python queuectl.py list --state completed
python queuectl.py list --state failed
```



### 5. Dead Letter Queue (DLQ)

List DLQ jobs:
```bash
python queuectl.py dlq list
```

Retry a DLQ job:
```bash
python queuectl.py dlq retry job-123
```

### 6. Configuration

Set global configuration:
```bash
python queuectl.py config set max-retries 5
python queuectl.py config set backoff-base 3
```

Get configuration:
```bash
python queuectl.py config get max-retries
```

**Expected Output:**
```
max-retries = 5
```

### 7. Stop Workers

Stop all workers gracefully:
```bash
python queuectl.py worker stop
```


### 8. Clear Jobs (for testing)

Clear all jobs from database:
```bash
python queuectl.py clear --yes
```

---

## Architecture Overview

### System Architecture

```mermaid
graph TB
    subgraph "User Interface"
        CLI[CLI Commands<br/>queuectl.py]
    end
    
    subgraph "Worker Processes"
        W1[Worker Process 1]
        W2[Worker Process 2]
        W3[Worker Process N]
    end
    
    subgraph "Core Components"
        WM[Worker Manager<br/>worker_manager.py]
        STORAGE[Storage Layer<br/>storage.py]
        WORKER[Worker Logic<br/>worker.py]
    end
    
    subgraph "Data Layer"
        DB[(SQLite Database<br/>queuectl.db)]
        JSON[workers.json<br/>Worker PID Tracking]
    end
    
    CLI --> |enqueue job| STORAGE
    CLI --> |start/stop| WM
    CLI --> |status/list| STORAGE
    
    WM --> |spawn| W1
    WM --> |spawn| W2
    WM --> |spawn| W3
    WM --> |track PIDs| JSON
    
    W1 --> |execute| WORKER
    W2 --> |execute| WORKER
    W3 --> |execute| WORKER
    
    WORKER --> |acquire job| STORAGE
    WORKER --> |update state| STORAGE
    
    STORAGE --> |read/write| DB
```

### Component Description

| Component | File | Responsibility |
|-----------|------|----------------|
| **CLI** | `queuectl.py` | User-facing command interface |
| **Storage Layer** | `queuectl/storage.py` | Database abstraction & business logic |
| **Worker Logic** | `queuectl/worker.py` | Job execution & retry handling |
| **Worker Manager** | `queuectl/worker_manager.py` | Process lifecycle management |
| **Schema** | `queuectl/schema.sql` | Database table definitions |

### Data Persistence

- **Database**: SQLite with WAL mode for better concurrency
- **Location**: `~/.queuectl/data/queuectl.db`
- **Worker Tracking**: `~/.queuectl/data/workers.json`
- **Tables**: 
  - `jobs`: 14 fields including id, command, state, attempts, priority, timeout, etc.
  - `config`: Key-value configuration storage
- **Indexes**: 4 optimized indexes for fast queries

### Database Schema

```mermaid
erDiagram
    JOBS {
        TEXT id PK
        TEXT command
        TEXT state
        INTEGER attempts
        INTEGER max_retries
        INTEGER timeout
        INTEGER backoff_base
        INTEGER priority
        DATETIME created_at
        DATETIME updated_at
        DATETIME next_retry_at
        TEXT error_message
        TEXT output
        TEXT locked_by
        DATETIME locked_at
    }
    
    CONFIG {
        TEXT key PK
        TEXT value
    }
    
    JOBS ||--o{ CONFIG : "uses defaults from"
```

---

## Job Lifecycle

### State Transition Diagram

```mermaid
stateDiagram-v2
    [*] --> Pending: enqueue job
    
    Pending --> Processing: worker acquires job
    
    Processing --> Completed: execution success<br/>(exit code = 0)
    Processing --> Failed: execution failed<br/>(exit code != 0)
    Processing --> Failed: timeout expired
    
    Failed --> Pending: retry scheduled<br/>(attempts < max_retries)
    Failed --> Dead: max retries reached<br/>(attempts >= max_retries)
    
    Dead --> Pending: manual DLQ retry
    
    Completed --> [*]
```

### Job States

| State | Description | Next Actions |
|-------|-------------|--------------|
| **pending** | Job waiting in queue | Worker acquires it |
| **processing** | Job being executed by worker | Success → completed, Failure → failed |
| **completed** | Job finished successfully | Terminal state |
| **failed** | Job failed but can retry | Retry after backoff OR move to DLQ |
| **dead** | Permanently failed (DLQ) | Manual retry only |

### Retry Logic with Exponential Backoff

**Formula**: `delay = backoff_base ^ attempts` seconds

**Example** (backoff_base=2, max_retries=3):
1. **1st attempt** (attempts=0): Execute immediately
2. **Fails** → Wait 2^1 = **2 seconds**
3. **2nd attempt** (attempts=1): Execute after 2s
4. **Fails** → Wait 2^2 = **4 seconds**
5. **3rd attempt** (attempts=2): Execute after 4s
6. **Fails** → Move to **DLQ** (max_retries=3 reached)

### Worker Job Acquisition Flow

```mermaid
sequenceDiagram
    participant W as Worker Process
    participant S as Storage Layer
    participant DB as SQLite Database
    
    loop Continuous Polling
        W->>S: acquire_job(worker_id)
        S->>DB: SELECT * FROM jobs<br/>WHERE state='pending'<br/>ORDER BY priority DESC, created_at ASC
        DB-->>S: Return job list
        
        alt Jobs Available
            S->>DB: UPDATE jobs SET locked_by=worker_id, state='processing'<br/>WHERE id=? AND locked_by IS NULL
            DB-->>S: rowcount (1 = success, 0 = race lost)
            
            alt Lock Acquired
                S-->>W: Return job
                W->>W: execute_job(subprocess)
                
                alt Success
                    W->>S: update_job(state='completed')
                else Failure
                    W->>S: handle_job_failure()
                    S->>S: Calculate next_retry_at
                    
                    alt Attempts < Max Retries
                        S->>DB: UPDATE state='failed', next_retry_at=?
                    else Max Retries Reached
                        S->>DB: UPDATE state='dead' (DLQ)
                    end
                end
            else Lock Failed (Race Condition)
                S-->>W: Return None
            end
        else No Jobs
            S-->>W: Return None
            W->>W: sleep(1 second)
        end
    end
```

---

## Configuration

### Global Configuration

Stored in database `config` table:

| Key | Default | Description |
|-----|---------|-------------|
| max-retries | 3 | Maximum retry attempts before DLQ |
| backoff-base | 2 | Base for exponential backoff calculation |

### Per-Job Configuration

Each job can override defaults:

| Field | Default | Description |
|-------|---------|-------------|
| timeout | 20 | Maximum execution time in seconds |
| max_retries | 3 | Retry limit for this job |
| backoff_base | 2 | Backoff base for this job |
| priority | 5 | Job priority (1-10, higher = more urgent) |

**Example:**
```bash
python queuectl.py enqueue '{
  "id": "custom-job",
  "command": "./long-script.sh",
  "timeout": 300,
  "max_retries": 5,
  "backoff_base": 3,
  "priority": 9
}'
```

---

## Testing Instructions

### Automated Test Suite

Run the comprehensive test suite:
```bash
python test.py
```

**Test Coverage:**
1. Basic job completion
2. Failed job retry and DLQ
3. Multiple workers (no overlap)
4. Job persistence
5. Invalid command handling

### Manual Testing Workflow


## Assumptions & Trade-offs

### Design Decisions

#### 1. SQLite vs JSON File Storage
**Decision**: SQLite with WAL mode

**Rationale**:
- ACID transactions for data integrity
- Efficient queries with indexes
- Built-in locking for concurrency
- No external dependencies

**Trade-off**: Added complexity for robustness

#### 2. Atomic Job Locking
**Decision**: SQL `WHERE locked_by IS NULL` condition

**Rationale**:
- Database enforces atomicity
- No race conditions possible
- Simple implementation

**Trade-off**: Couples locking to database

#### 3. Long-Running Workers vs On-Demand
**Decision**: Long-running worker processes

**Rationale**:
- No startup overhead per job
- Always ready to process
- Standard pattern (like Celery, RabbitMQ)

**Trade-off**: Resource usage for responsiveness

#### 4. Priority Scheduling (Non-Preemptive)
**Decision**: Non-preemptive priority queue with age-based tie-breaking

**Rationale**:
- Simple implementation
- No job interruption complexity
- Age-based prevents starvation

**Trade-off**: Simplicity over immediate preemption

### Simplifications

1. **No Job Dependencies**: Jobs execute independently (no job chains)
2. **No Scheduled Jobs**: No `run_at` future scheduling (bonus feature)
3. **Single Machine**: No distributed workers across multiple machines
4. **Basic Metrics**: No comprehensive metrics dashboard (bonus feature)
5. **Single Queue**: No multiple named queues

### Edge Cases Handled

- **Race Conditions**: Atomic SQL ensures no duplicate execution
- **Worker Crashes**: Jobs unlock automatically (NULL locked_by on restart)
- **Database Corruption**: WAL mode provides crash recovery
- **Invalid Commands**: Gracefully fail and retry or move to DLQ
- **Timeout Exceeded**: Kill subprocess and mark as failed
- **Stale Worker Entries**: Automatic cleanup on start/status/stop
- **Priority Starvation**: Age-based priority boost every 5 minutes

---