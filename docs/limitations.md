# Known limitations and trade-offs

- The default broker is an application-owned SQLite queue on one machine. WAL and
  transactional writes support local recovery; they do not provide a distributed
  broker, replicated availability, a scheduler or a production SLA. A writable
  local filesystem is part of the recovery assumption.
- Async orchestration moves blocking database calls off the event loop. SQLite
  still serializes writers; the project establishes no distributed throughput or
  multi-region scaling claim. No production benchmark is inferred from synthetic
  runs.
- Delivery can repeat. The idempotency guarantee covers the local transaction's
  ledger, entity state and outbox row. It does not cover arbitrary external side
  effects or exactly-once end-to-end delivery.
- The outbox is persisted and reconciled locally. It is not delivered to BigQuery,
  and no cross-service transaction or cloud analytical consistency is implemented.
- The optional official Pub/Sub emulator bridge was exercised for publish, pull,
  durable inbox acceptance and acknowledgement. It is a bounded smoke adapter,
  not a long-running production subscriber or a complete mapping of Pub/Sub retry,
  ordering, IAM, retention and dead-letter behavior.
- The emulator bridge acknowledges external delivery after durable local enqueue,
  before domain processing. The SQLite inbox must therefore be retained after that
  acknowledgement. Domain completion is visible through local report/ledger state,
  not implied by the external ack alone.
- Cloud Run, Firestore and BigQuery describe a possible GCP architecture. No cloud
  deployment or those service adapters are claimed. The Firestore emulator was
  evaluated in documentation, not used to establish transaction compatibility.
- Business scope is a small e-commerce lifecycle. Sequence gaps wait through bounded
  retries rather than an unbounded reorder buffer. If prerequisites do not arrive
  in time, the event is dead-lettered and requires controlled replay.
- Retry backoff is capped exponential delay without jitter. This is adequate for
  deterministic local scenarios, but coordinated retry storms across distributed
  consumers have not been evaluated. Per-round attempts are bounded; operator
  redrive is separately limited to three rounds.
- A late flag uses the source envelope's receipt and origin timestamps. It is not
  an independently measured transport-latency histogram and does not prove that
  an upstream clock is correct. Lateness is observed rather than automatically
  rejected.
- Contracts support the two checked-in schema versions. Version 2 requires an
  additional correlation ID; neither arbitrary schema negotiation nor automatic
  migration of unsupported events is implemented. Schema files are packaged for
  installed-wheel lookup as well as source-tree execution.
- Identical IDs with different canonical business content are rejected. Canonical
  hashing excludes receipt time but otherwise preserves the supported envelope;
  this is not semantic equivalence across arbitrary schemas or serializers.
- The producer commits deliveries independently. A producer failure can leave an
  accepted prefix and a retry can duplicate it. The consumer, rather than an
  exactly-once publishing claim, handles that repeat safely.
- Dead-letter history and attempt rows can outlive a replayed incident. They are
  not a deduplicated count of root causes; current delivery status determines active
  backlog. No notification, incident-assignment or automatic remediation service
  is included.
- Raw local inputs, delivery history and report construction are intended for small
  synthetic workloads. There is no large-file streaming adapter, automatic retention,
  migration framework, online backup or external access-control layer.
- The shared editorial integration schema remains draft 0.1 and requires consumer
  acceptance. Static evidence comes from actual local processing; fixtures alone
  are not operational evidence. The portfolio site is not part of this project.
