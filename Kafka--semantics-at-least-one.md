# Kafka Idempotence and Transactions

In kafka we have semantics ,we have semantics **at least one** ,when we send message to producer it will send the ack ,if acknowledgement got lost then producer keep retry to send that message .In this case we use idempotence on broker.  
<img width="1256" height="506" alt="Screenshot 2025-09-20 at 10 58 57 AM" src="https://github.com/user-attachments/assets/2edb4f8c-fe6d-4b00-b7ee-e7d0d39368a4" />



In this case we use **idempotence on the broker**.  
We will send one id to the broker inside partitions. If the producer sends that message again, it has the same id attached, so the broker knows that the message is already written in partitions.
<img width="1239" height="635" alt="Screenshot 2025-10-02 at 5 23 33 PM" src="https://github.com/user-attachments/assets/1f6ce29f-2670-48fc-81df-4676d030a172" />


---

## How Idempotence Works in Kafka

When `enable.idempotence=true` on producer:

- Producer assigns a **Producer ID (PID)** when it first connects to the broker.
- Each message has a **sequence number per partition**.
- If the producer retries a message (because ack was lost), it will resend with the same PID + sequence number.
- The broker checks:
  - If it has already stored a record with that sequence → ignore duplicate.
  - If sequence number is higher → accept and append.

###  Scenario
Producer A sends msg1 to Kafka.

- The broker writes it successfully, but the ack is lost on the way back.
- Producer A thinks it failed → it retries sending msg1.
<img width="1251" height="600" alt="Screenshot 2025-09-20 at 11 08 07 AM" src="https://github.com/user-attachments/assets/2e69cf09-7988-4722-a57d-699e2e533eea" />


#### What Happens with Idempotence Enabled
- Producer A has a Producer ID (PID) and keeps a sequence number per partition.
- First time it sends msg1 → `(PID=123, seq=5)`.
- Broker appends `(PID=123, seq=5)` to the log.
- Ack is lost.
- Producer retries → sends msg1 again with the same seq=5.
- Broker checks:
  - Already has `(PID=123, seq=5)` written.
  - Discards duplicate.

 Producer may retry, but broker ensures it doesn’t get written again.

#### Without Idempotence
- Producer retries msg1 (no PID/sequence check).
- Broker sees it as a new record.
- Appends again → duplicate appears in partition.

###  Important Point
- The producer doesn’t “know” the broker already has msg1 — it retries because it lost the ack.
- The broker is the one that deduplicates using `(PID, partition, sequence number)`.
- To the consumer (with `isolation.level=read_committed`), msg1 appears only once.

---

## Producer Crash & Exactly Once Semantics
If producer crashed, it creates a new id.  
For end-to-end exactly-once, we need **all systems** to support exactly-once. Kafka provides tools:

- If I am sending a msg1 (id=1) and msg2 (id=2), msg1 is successful but msg2 failed.
- Then producer retries it, it can handle to different partitions.
- We need to enhance the consumer: double-check what was written, and at the end consumer will check what is the last message we have sent.

Producer also has producer id.  
For lookup it uses a hash map (map has producer id and sequences of ids).  
If broker crashes, it recovers the metadata from topics.

---

## Transactions

Transactions = multi-topic and multi-partition atomic writes.  
If I write to multiple topics or multiple partitions, either all writes are visible or none at all.

On the producer side:
- We need to assign a **unique transaction id** to the producer.
- It must be unique in the cluster.
- 2 producers can’t have the same transaction id.
<img width="602" height="313" alt="Screenshot 2025-10-02 at 5 28 06 PM" src="https://github.com/user-attachments/assets/6d4b39d9-799f-469f-bc8a-209b211ca993" />



---

## Transaction Coordinator

There is a **transaction coordinator** running on the broker side.  
It runs distributed, tracks which partitions and topics are involved in transactions, and what is the status (OPEN, COMMITTED, ABORTED).
<img width="1223" height="765" alt="Screenshot 2025-09-20 at 12 13 55 PM" src="https://github.com/user-attachments/assets/f5862ffd-6870-435a-a85c-fd841ba1c93e" />


###  Responsibilities of the Transaction Coordinator
- **Track transaction lifecycle**  
  - When a producer calls `beginTransaction()`, the coordinator marks it as OPEN.
  - Keeps a record of:
    - Which transactional.id (producer instance) is involved.
    - Which partitions and topics are touched.
    - Current status (OPEN, PREPARE_COMMIT, COMMITTED, ABORTED).

- **Maintain transaction state**  
  - Transaction states are written into an internal Kafka topic called `__transaction_state`.
  - Ensures durability and recovery if a coordinator broker crashes.

- **Handle commit / abort**  
  - `commitTransaction()` → coordinator writes COMMIT markers to all partitions.
  - Consumers with `isolation.level=read_committed` see the records.
  - `abortTransaction()` → coordinator writes ABORT markers.
  - Consumers ignore those uncommitted writes.

- **Producer fencing**  
  - Only one active producer with a given transactional.id is allowed.
  - If another producer connects with the same transactional.id, the old one is fenced.

- **Timeout management**  
  - If a transaction stays OPEN too long without commit/abort, coordinator aborts automatically (`transaction.timeout.ms`).

---

## Transaction States
- **OPEN** → transaction started, records being written.  
- **PREPARE_COMMIT** → commit initiated, commit markers being written.  
- **COMMITTED** → transaction committed, data visible.  
- **ABORTED** → transaction aborted, data discarded.  

---

## Distributed Nature
- Just like group coordinators, transaction coordinators are distributed across brokers.
- Each transactional.id is mapped to exactly one coordinator broker using hashing.
- Coordinator persists its state to the replicated `__transaction_state` topic.
- If one broker fails, another can take over.

---

## Commit vs Abort Markers
- **COMMIT marker**  
  - Written when producer calls `commitTransaction()`.
  - Means: “All messages from this transaction are valid.”
  - Consumers with `isolation.level=read_committed` can now read them.

- **ABORT marker**  
  - Written if the producer crashes, aborts, or times out.
  - Means: “All messages from this transaction should be ignored.”
  - Consumers skip those records.

---

## Important Points
- Records are **always written to the log** (even aborted messages exist on disk).  
- Avoids complexity of rollback/log deletion.  
- **Consumer controls visibility**:  
  - `read_committed` → hides uncommitted/aborted messages.  
  - `read_uncommitted` (default) → shows everything.  
- **Garbage collection**:  
  - Aborted records remain until log compaction/retention deletes them.  

---

## High Water Mark (HWM)
Each partition in Kafka has multiple replicas (leader + followers).

<img width="1261" height="319" alt="Screenshot 2025-09-20 at 12 35 21 PM" src="https://github.com/user-attachments/assets/e0224ec7-ad4f-4d61-80f5-4c930ad5ae3c" />


- HWM = offset up to which all in-sync replicas (ISR) have replicated data.
- Messages with offset ≤ HWM are **committed** (safe, visible to consumers).
- Messages with offset > HWM are not yet committed (on leader only).

Before the producer sends data to partitions ,it needs to register those partitions on the transaction coordinator.
<img width="602" height="319" alt="Screenshot 2025-10-02 at 5 29 02 PM" src="https://github.com/user-attachments/assets/dbef9b06-b696-4a69-afa1-26bd3b8ae016" />


---

## Crash Scenarios

### 1. Crash in the Middle of a Transaction
- Producer has transactional.id=inventory-service-1.
- Calls `beginTransaction()`, writes some records.
- Crash before `commitTransaction()`.
- Records are written but marked as part of an OPEN transaction.
- Transaction Coordinator tracks them as OPEN.

### 2. New Producer Instance
- App restarts, creates new producer with same transactional.id.
- Calls `initTransactions()`.
- Broker maps transactional.id → Coordinator.
- Coordinator sees an OPEN transaction, aborts it.
- Coordinator bumps producer epoch (fencing).
- New producer gets same producerId, higher epoch.
- Old producer is fenced with `ProducerFencedException`.

### 3. Consumer Side
- Until COMMIT marker is written, `read_committed` consumers will not deliver records.
- Once ABORT marker is written, consumers skip them.
- `read_uncommitted` consumers still see them.
At the consumer side there is no filtering ,consumer checks read committed msg only ,if there is abort marked msg don’t return any msg.consumer drops all msg that marked abort.
<img width="1195" height="633" alt="Screenshot 2025-09-20 at 12 22 04 PM" src="https://github.com/user-attachments/assets/e74ac052-e484-4016-90d5-e38eb044d5ef" />


### 4. Timeouts & Safety
- `transaction.timeout.ms` defines max OPEN duration.
- Coordinator auto-aborts if no commit/abort.
- Consumers honor abort markers.

---

If in transaction producer got crashes ,new producer comes and old transaction got aborted.New transaction starts ,here there is transactionId,when producer up so we need to special call with inmate method with same transaction id, inside broker it need to register ,then transition coordinator see this msg and check there is already open transaction going on ,so broker abort old transaction and allow the producer in init it self and assign old producerId.There are some timeouts at consumer side if it is aborted it will discards that transitions.
<img width="601" height="389" alt="Screenshot 2025-10-02 at 5 31 24 PM" src="https://github.com/user-attachments/assets/7ca5afa1-8794-4c8f-87c6-27dc2fc8fcb5" />


## Broker Crash Scenario
### Case 1: Transaction Coordinator Broker Dies
- Each transactional.id is mapped to a coordinator broker.
- Coordinator persists state in `__transaction_state`.

If broker dies:
- Kafka elects a new leader for `__transaction_state`.
- New broker takes over as coordinator.
- Replays log, rebuilds transaction states.

Producer side:
- While coordinator unavailable, `commitTransaction()` / `abortTransaction()` fail or block.
- Producer refreshes metadata, discovers new coordinator.
- Session re-established, transaction still valid.


 Net effect: Nothing is lost. Transaction is still OPEN, can be committed/aborted once reconnected.
