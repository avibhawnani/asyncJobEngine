# Async Job Processing System — Interview Questions & Answers

> Targeted at Java SDE-1 / SDE-2 roles (2026). Every question maps directly to this project.

---

## 1. Project Overview & Design

### Q1.1 Walk me through your project in 2 minutes.
**[Easy]**

I built a DB-backed async job processing system using Spring Boot 3 and PostgreSQL. Clients submit jobs via a REST API — each job is persisted with status PENDING. A scheduled poller runs every 5 seconds, fetches a batch of pending jobs, claims them atomically using JPA optimistic locking, and submits them to a ThreadPoolExecutor. Each job type (EMAIL, REPORT) has its own handler following the Strategy Pattern. Failed jobs retry up to 3 times before being marked DEAD. The system supports graceful shutdown, custom Actuator health indicators, and can be horizontally scaled by deploying multiple instances against the same database.

### Q1.2 Why did you use database polling instead of Kafka or RabbitMQ?
**[Medium]**

For internal job processing at low-to-medium volume, DB polling eliminates an entire infrastructure component. Kafka adds operational overhead — broker tuning, partition management, consumer group coordination. With DB polling, the database I already have IS the queue. The tradeoff is latency (seconds vs milliseconds) and throughput (hundreds/sec vs tens of thousands/sec), but for use cases like sending emails or generating reports, sub-second latency isn't needed. If volume grows, the handler layer is fully decoupled from the delivery mechanism, so migrating to Kafka only requires replacing the poller with a KafkaListener — zero changes to business logic.

### Q1.3 Why did you choose Spring Boot for this project?
**[Easy]**

Spring Boot provides production-ready defaults — embedded Tomcat, auto-configured DataSource, Spring Data JPA for repository boilerplate, built-in scheduling via @Scheduled, Actuator for health endpoints, and profile-based configuration. It lets me focus on business logic rather than infrastructure wiring. The dependency injection container also makes the Strategy Pattern trivial to implement — Spring auto-discovers handler beans and injects them into a Map.

### Q1.4 How does data flow through your application layers?
**[Easy]**

The flow follows clean layered architecture: Controller receives HTTP requests and validates input → Service contains business logic and transaction boundaries → Repository handles database access via Spring Data JPA → Worker (JobPoller) runs on a scheduled thread, fetches pending jobs through the Service layer, and dispatches them to the ThreadPoolExecutor → Handlers execute the actual job logic. Each layer only depends on the layer below it. The Controller never touches the Repository directly, and the Worker never touches the Controller.

### Q1.5 What would you change if this was handling 10,000 jobs per second?
**[Hard]**

At that volume, DB polling becomes a bottleneck — constant SELECT queries strain the database. I'd migrate to Kafka: publish jobs to a topic on submission, replace the poller with a KafkaListener, and use consumer groups for parallelism. The jobs table would become an audit log written after processing. I'd also consider partitioning by job type for independent scaling, adding backpressure via Kafka consumer pause/resume, and using a dead-letter topic instead of a DEAD status column.

---

## 2. Java & Spring Boot Internals

### Q2.1 What does @SpringBootApplication actually do under the hood?
**[Easy]**

It's a meta-annotation combining three things: @Configuration (marks the class as a source of bean definitions), @EnableAutoConfiguration (tells Spring Boot to auto-configure beans based on classpath dependencies — e.g., if spring-boot-starter-data-jpa is present, it auto-configures a DataSource and EntityManagerFactory), and @ComponentScan (scans the current package and sub-packages for @Component, @Service, @Repository, @Controller beans).

### Q2.2 Explain the difference between @Component, @Service, @Repository, and @Controller.
**[Easy]**

Functionally they're all @Component — Spring registers them as beans. The distinction is semantic: @Controller marks REST/web layer, @Service marks business logic, @Repository marks data access (and adds automatic exception translation from SQL exceptions to Spring's DataAccessException). Using the right stereotype makes intent clear and enables layer-specific features like @RestControllerAdvice only applying to controllers.

### Q2.3 How does @RequiredArgsConstructor work with dependency injection?
**[Medium]**

Lombok's @RequiredArgsConstructor generates a constructor with parameters for all final, non-initialized fields. Since Spring Boot 4.x (and recommended since Spring 4.3), a single-constructor class doesn't need @Autowired — Spring automatically uses it for injection. So `@RequiredArgsConstructor` + `private final JobService jobService` is equivalent to writing an explicit `@Autowired` constructor, but with less boilerplate.

### Q2.4 What is @ConfigurationProperties and why use it over @Value?
**[Medium]**

@ConfigurationProperties provides type-safe, structured binding of external config. In my project, `JobProperties` binds all `job.*` properties into a POJO with nested classes (Poller, Executor). Benefits over @Value: refactoring-safe (rename a field, IDE catches it), validates at startup, supports nested structures, and testable as a regular object. @Value is fine for one-off values, but for a group of related config, @ConfigurationProperties is the production standard.

### Q2.5 What does @Transactional(readOnly = true) actually do?
**[Medium]**

It hints to the JPA provider and the JDBC driver that no writes will happen. Hibernate skips dirty-checking on managed entities (performance gain). Some JDBC drivers route read-only transactions to database replicas. The underlying database may also apply read-committed snapshot isolation more aggressively. In my project, I use it on `getJobStatus()` and `fetchPendingJobs()` — methods that only SELECT, never UPDATE.

### Q2.6 How does Spring's @Scheduled work? What thread does it run on?
**[Medium]**

@Scheduled registers a method with Spring's TaskScheduler, which by default uses a single-threaded ScheduledExecutorService. The annotated method runs on this scheduler thread. I used `fixedDelayString` (not `fixedRate`) — meaning the next invocation starts N milliseconds after the previous one FINISHES, preventing overlapping executions. The delay value is externalized via `${job.poller.interval}` so it can be tuned per environment.

### Q2.7 What are Spring Profiles and how did you use them?
**[Easy]**

Profiles let you activate different configurations per environment. I have three: default (application.properties — Postgres for production), dev (application-dev.properties — H2 in-memory for local development), and test (application-test.properties — H2 with faster polling for integration tests). Activated via `--spring.profiles.active=dev` or `@ActiveProfiles("test")` in tests. Profile-specific properties override the defaults.

### Q2.8 What is the bean lifecycle in Spring? When does @PreDestroy fire?
**[Medium]**

Bean lifecycle: instantiate → inject dependencies → @PostConstruct → bean is ready → (application runs) → @PreDestroy → garbage collected. @PreDestroy fires when the ApplicationContext is closing — triggered by SIGTERM, SIGINT, or explicit context.close(). In my project, both JobPoller and AsyncExecutorConfig use @PreDestroy for graceful shutdown: the poller stops accepting new work, and the executor waits for in-flight jobs to complete.

---

## 3. Concurrency & Multithreading

### Q3.1 Why did you use ThreadPoolExecutor instead of @Async?
**[Medium]**

@Async creates a proxy and manages threading transparently, but gives less control over pool sizing, queue capacity, and rejection policies. With ThreadPoolExecutor, I explicitly control: core/max pool size (externalized), queue capacity (bounded at 100 to prevent OOM), rejection policy (CallerRunsPolicy for back-pressure), and thread naming (for log traceability). In a job processing system, this level of control matters — you need to tune concurrency based on job characteristics and system resources.

### Q3.2 Explain CallerRunsPolicy. Why did you choose it?
**[Medium]**

When the thread pool's queue is full and all threads are busy, CallerRunsPolicy makes the submitting thread (the poller thread) execute the task itself. This provides natural back-pressure: the poller can't fetch more jobs because it's busy running one. Alternatives: AbortPolicy throws an exception (job lost), DiscardPolicy silently drops it (job lost), DiscardOldestPolicy drops the oldest queued job (data loss). CallerRunsPolicy is the only policy that guarantees no task is ever lost.

### Q3.3 Why AtomicBoolean for the shutdown flag? Why not a regular boolean?
**[Medium]**

A regular boolean written by the main thread (via @PreDestroy) might not be visible to the scheduler thread due to CPU caching and the Java Memory Model. Each thread can cache variables in CPU registers/L1 cache. AtomicBoolean guarantees visibility across threads — when one thread sets it to true, all other threads see the change immediately. You could also use `volatile boolean`, but AtomicBoolean provides atomic read-modify-write operations and is the idiomatic choice for thread-safe flags.

### Q3.4 What is a race condition? Where could one occur in your system?
**[Hard]**

A race condition is when behavior depends on the non-deterministic timing of thread execution. In my system, the main race condition is: two poller instances (different app servers) both fetch the same PENDING job and both try to mark it PROCESSING. Without protection, the job would be processed twice. I solve this with optimistic locking — the @Version field ensures only one UPDATE succeeds. The loser gets OptimisticLockException and skips the job. The race window is tiny (just the gap between SELECT and UPDATE), so collisions are rare in practice.

### Q3.5 What happens if a worker thread throws an uncaught exception?
**[Medium]**

In my code, the `executeJob()` method wraps everything in try-catch, so exceptions are caught and routed to `handleFailure()`. But if an uncaught exception somehow escaped (e.g., an Error), ThreadPoolExecutor handles it depending on how the task was submitted. With `submit()` (which I use), the exception is captured in the Future — the thread stays alive. With `execute()`, the thread dies and a new one is created. Either way, the pool continues operating. The job would be stuck in PROCESSING status — a monitoring alert on stale PROCESSING jobs would catch this.

### Q3.6 Explain the difference between execute() and submit() on ThreadPoolExecutor.
**[Medium]**

`execute(Runnable)` runs the task with no return value. If it throws an unchecked exception, the thread dies and gets replaced. `submit(Runnable/Callable)` wraps the task in a FutureTask — exceptions are captured inside the Future rather than killing the thread. I use `submit()` because I don't want worker threads dying on job failures. The tradeoff is that swallowed exceptions are silent unless you call `future.get()`, but my try-catch inside `executeJob()` handles all exceptions explicitly.

### Q3.7 Can two threads inside the same JVM process the same job?
**[Medium]**

No, by design. The poller runs on a single scheduler thread (Spring's default), so it processes the batch sequentially. Each job is claimed (markProcessing) before being submitted to the thread pool. The claim happens synchronously on the poller thread. Once claimed, the job's status is PROCESSING — subsequent poll cycles won't fetch it because the query filters `WHERE status = 'PENDING'`. So even within one instance, there's no overlap.

---

## 4. Database & JPA/Hibernate

### Q4.1 Explain optimistic locking with @Version. How does the SQL look?
**[Medium]**

@Version tells JPA to add a version check to every UPDATE statement. When I call `save(job)`, Hibernate generates: `UPDATE jobs SET status='PROCESSING', version=2, updated_at=... WHERE id='abc' AND version=1`. If the row's version is still 1, the update succeeds and sets it to 2. If another transaction already changed the version (race condition), 0 rows are affected, and Hibernate throws OptimisticLockException. The application catches this and skips the job. No database locks are held at any point.

### Q4.2 Optimistic vs Pessimistic Locking — when would you use each?
**[Hard]**

Optimistic locking (what I used): best when conflicts are rare. No locks held, high throughput, works across multiple app instances. Cost: you detect conflicts after the fact and must handle retries. Pessimistic locking (SELECT FOR UPDATE): best when conflicts are frequent and you can't afford retries. Holds a row-level lock until the transaction commits. Cost: reduced throughput, risk of deadlocks, other transactions block waiting. For my job system, the conflict window is tiny (milliseconds between poll and claim), so optimistic locking is ideal. I'd use pessimistic locking for something like seat reservation where two users picking the same seat is common.

### Q4.3 What is the N+1 query problem? Does your project have it?
**[Medium]**

N+1 happens when you load a parent entity, then Hibernate lazily loads each child with a separate query — 1 query for the parent + N queries for N children. My Job entity has no relationships (no @OneToMany, @ManyToOne), so N+1 doesn't apply here. If I added a `List<JobLog>` relationship, I'd use `@EntityGraph` or `JOIN FETCH` in the repository query to load them eagerly in a single query.

### Q4.4 Why did you use GenerationType.UUID instead of IDENTITY or SEQUENCE?
**[Medium]**

UUID generation happens in the JVM, not the database — no round-trip needed to get the ID before INSERT. This is important for batch inserts (Hibernate can batch them without needing per-row ID lookups). UUIDs also work across database shards and are safe for distributed ID generation. The tradeoff: UUIDs are 128-bit vs 64-bit integers, slightly larger indexes. For a job system where the ID is used as an API response (not a foreign key in tight loops), UUIDs are the better choice.

### Q4.5 What does spring.jpa.open-in-view=false do? Why did you set it?
**[Medium]**

Open-in-view keeps the Hibernate Session open for the entire HTTP request — even in the controller layer. This means lazy-loaded relationships can be accessed in the view/controller, but it also means database connections are held longer than necessary. I set it to false because: (1) it blurs transaction boundaries — you think you're outside a transaction but queries still run, (2) it can cause subtle N+1 issues in controllers, (3) in a production system, holding DB connections during response serialization wastes connection pool capacity. Better to eagerly load what you need in the service layer.

### Q4.6 What is @JdbcTypeCode(SqlTypes.JSON) and why did you use it?
**[Medium]**

It tells Hibernate 6 to map the field to the database's native JSON column type. For PostgreSQL, this becomes `jsonb` (supports indexing and JSON operators). For H2 (used in tests), it becomes `json`. This avoids hardcoding `columnDefinition="jsonb"` which would break H2 tests. It's the portable, Hibernate 6 way to handle JSON columns across databases.

### Q4.7 What is the difference between save() and saveAndFlush() in Spring Data JPA?
**[Easy]**

`save()` marks the entity as managed in the persistence context but doesn't immediately write to the database — Hibernate flushes at transaction commit or before certain queries. `saveAndFlush()` forces an immediate SQL INSERT/UPDATE. I use `save()` because I don't need the immediate flush — the transaction commits at the end of the @Transactional method anyway. `saveAndFlush()` is useful when you need the generated ID immediately or want to trigger constraint violations right away.

---

## 5. System Design & Architecture

### Q5.1 How would you horizontally scale this system?
**[Medium]**

Deploy N instances of the application pointing at the same PostgreSQL database. Each instance runs its own poller and thread pool. Optimistic locking guarantees each job is processed by exactly one instance — if two instances fetch the same job, the second one gets OptimisticLockException and skips it. No distributed coordination needed. To scale further: increase poll batch size, increase executor pool size per instance, or add database read replicas for the status query.

### Q5.2 What happens if an instance crashes while processing a job?
**[Hard]**

The job stays in PROCESSING status forever — it's neither retried nor completed. This is the "stuck job" problem. Solutions: (1) Add a `started_processing_at` timestamp. A scheduled cleanup job finds rows where `status=PROCESSING AND started_processing_at < NOW() - timeout` and resets them to PENDING. (2) Use a lease-based model where PROCESSING jobs have a TTL — if not completed within the TTL, they're eligible for re-polling. I'd add this cleanup job as a follow-up improvement.

### Q5.3 Design a priority queue for jobs. How would you modify the system?
**[Hard]**

Add a `priority` INT column (0=low, 1=normal, 2=high) to the jobs table. Change the poller query to `ORDER BY priority DESC, created_at ASC` — high-priority jobs are fetched first, with FIFO within the same priority. Index on `(status, priority, created_at)` for performance. For strict priority isolation (high-priority jobs should never wait behind low-priority ones), use separate thread pools per priority level. The rest of the system (handlers, retry logic) stays unchanged.

### Q5.4 How would you add job scheduling (run at a future time)?
**[Medium]**

Add a `scheduled_at` TIMESTAMP column, defaulting to `NOW()` for immediate jobs. Change the poller query to `WHERE status = 'PENDING' AND scheduled_at <= NOW()`. For retry with exponential backoff, set `scheduled_at = NOW() + (2^retryCount * base_delay)` in `handleFailure()`. Add an index on `(status, scheduled_at)` to keep the query fast. No architectural changes needed — just a query filter change.

### Q5.5 What is back-pressure and where does it appear in your system?
**[Medium]**

Back-pressure is a mechanism to slow down producers when consumers can't keep up. In my system it appears in two places: (1) The ThreadPoolExecutor has a bounded queue (capacity 100) with CallerRunsPolicy — if the queue is full, the poller thread itself runs the task, which naturally slows down polling. (2) The batch size (10 jobs per poll) limits how many jobs are fetched per cycle. Without these, the poller could overwhelm the thread pool or cause OOM from unbounded queueing.

---

## 6. Design Patterns & SOLID Principles

### Q6.1 Explain the Strategy Pattern in your handler design.
**[Easy]**

The Strategy Pattern defines a family of algorithms (job handlers), encapsulates each one, and makes them interchangeable. In my system: `JobHandler` is the strategy interface with `void handle(Job job)`. `EmailJobHandler` and `ReportJobHandler` are concrete strategies. `HandlerRegistry` is the context that selects the right strategy based on `job.getType()`. The caller (JobPoller) doesn't know which handler runs — it just calls `handlerRegistry.getHandler(type).handle(job)`.

### Q6.2 How does your handler design follow the Open/Closed Principle?
**[Medium]**

Open/Closed Principle: classes should be open for extension but closed for modification. To add a new job type like INVOICE: (1) Create `InvoiceJobHandler implements JobHandler`, annotate with `@Component("INVOICE")`. (2) Done. Spring auto-discovers the new bean and adds it to the `Map<String, JobHandler>` injected into HandlerRegistry. Zero changes to HandlerRegistry, JobPoller, JobService, or any existing code. The system is extended by addition, not modification.

### Q6.3 Where do you apply the Single Responsibility Principle?
**[Easy]**

Every class has one reason to change: `JobController` — only changes if API contracts change. `JobService` — only changes if business rules change. `JobPoller` — only changes if polling/dispatching logic changes. `HandlerRegistry` — only changes if handler resolution logic changes. `EmailJobHandler` — only changes if email processing logic changes. `AsyncExecutorConfig` — only changes if thread pool configuration changes. No class does two jobs.

### Q6.4 How does Dependency Inversion apply in your project?
**[Medium]**

High-level modules (JobPoller) depend on abstractions (JobHandler interface), not concrete implementations (EmailJobHandler). The poller calls `handlerRegistry.getHandler(type)` which returns a `JobHandler` — it never references `EmailJobHandler` directly. If I swap the email implementation (e.g., switch from SMTP to SendGrid), the poller doesn't change. Spring's constructor injection wires the concrete implementations at runtime.

### Q6.5 Is HandlerRegistry a Factory or a Registry? What's the difference?
**[Medium]**

It's a Registry, not a Factory. A Factory creates new instances on each call. A Registry holds pre-created instances and returns the appropriate one by key. My HandlerRegistry receives all JobHandler beans at construction time (via Spring DI) and stores them in an immutable Map. Calling `getHandler("EMAIL")` always returns the same singleton EmailJobHandler instance. If handlers needed per-request state, I'd use a Factory pattern with `Supplier<JobHandler>` instead.

---

## 7. Error Handling & Resilience

### Q7.1 What is a poison-pill job? How does your system handle it?
**[Medium]**

A poison-pill job is one that always fails — bad payload, buggy handler, or an unrecoverable error. Without protection, it would retry forever, consuming resources. My system handles it with bounded retries: after 3 failures, the job is marked DEAD and removed from the polling loop. Dead jobs are visible via `GET /jobs/dead` (paginated) so operators can inspect and manually retry after fixing the root cause via `POST /jobs/{id}/retry`.

### Q7.2 Why did you use @RestControllerAdvice instead of try-catch in controllers?
**[Easy]**

@RestControllerAdvice centralizes exception handling across all controllers in one place. Without it, every controller method would need its own try-catch blocks — duplicated error formatting, inconsistent error responses, and easy to forget. With it, I define the mapping once: `JobNotFoundException → 404`, `InvalidJobStateException → 409`, `MethodArgumentNotValidException → 400`. Every controller gets consistent error responses automatically. It's the Separation of Concerns principle applied to error handling.

### Q7.3 What HTTP status code do you return for retrying a non-DEAD job? Why?
**[Easy]**

409 Conflict. It means "the request conflicts with the current state of the resource." Retrying a PENDING or PROCESSING job doesn't make sense — it's not in a retryable state. 409 is more specific than 400 (Bad Request) because the request format is valid, it's the resource's state that prevents the action. The response body includes a message explaining: "Only DEAD jobs can be retried. Current status: PROCESSING".

### Q7.4 What happens if the database is temporarily down during a poll cycle?
**[Medium]**

The `fetchPendingJobs()` call throws a DataAccessException. Since the poller's `poll()` method doesn't catch this, it propagates up to Spring's scheduler, which logs the exception and schedules the next poll after the fixedDelay. The system self-heals when the database comes back — the next poll succeeds and processing resumes. No manual intervention needed. For added resilience, I could add a try-catch in `poll()` to log a specific warning and prevent the exception from reaching the scheduler.

### Q7.5 How would you add exponential backoff to retries?
**[Medium]**

Add a `next_retry_at` TIMESTAMP column to the jobs table. In `handleFailure()`, calculate: `nextRetryAt = Instant.now().plus(Duration.ofSeconds((long) Math.pow(2, retryCount) * 5))` — so retry delays are 5s, 10s, 20s. Change the poller query to: `WHERE status = 'PENDING' AND next_retry_at <= NOW()`. Add an index on `(status, next_retry_at)`. This prevents rapid-fire retries that could overload downstream systems.

---

## 8. API Design & REST

### Q8.1 Why did you return 201 Created instead of 200 OK for job submission?
**[Easy]**

201 Created is semantically correct — a new resource (the job) was created as a result of the request. 200 OK means the request succeeded but doesn't communicate that something was created. Using precise HTTP status codes makes the API self-documenting and helps clients handle responses correctly. Some REST clients and frameworks distinguish between 200 and 201 for caching and retry behavior.

### Q8.2 Is your POST /jobs endpoint idempotent? Should it be?
**[Hard]**

No, it's not idempotent — calling it twice creates two jobs. For many use cases this is fine (fire-and-forget job submission). To make it idempotent: accept an `idempotencyKey` (UUID) from the client, store it in a unique column on the jobs table. On duplicate submission, return the existing job's ID instead of creating a new one. This prevents double-processing when clients retry after a network timeout. It's a production improvement I'd add if clients need exactly-once submission guarantees.

### Q8.3 How does pagination work on your GET /jobs/dead endpoint?
**[Easy]**

Spring Data's `Pageable` parameter is automatically populated from query params: `?page=0&size=20&sort=createdAt,desc`. The `@PageableDefault(size = 20, sort = "createdAt")` sets defaults when no params are provided. The repository method `findByStatus(JobStatus.DEAD, pageable)` returns a `Page<Job>` which includes content, totalElements, totalPages, and page metadata. The response is JSON-serialized with all this info so clients can implement pagination UI.

### Q8.4 How do you validate incoming request bodies?
**[Easy]**

Two layers: (1) Bean Validation via `@Valid` on the controller parameter + `@NotBlank` / `@NotNull` on DTO fields. Spring auto-validates and throws `MethodArgumentNotValidException` if constraints fail — my `GlobalExceptionHandler` catches it and returns a 400 with field-level error messages. (2) Business validation in the service layer — `handlerRegistry.supports(type)` rejects unsupported job types with `IllegalArgumentException`, also caught and returned as 400.

### Q8.5 Why did you use Java Records for DTOs?
**[Medium]**

Records are immutable by design — fields are final, constructor auto-generated, equals/hashCode/toString included. This matches DTO semantics perfectly: DTOs are data carriers that shouldn't be modified after creation. Records also reduce boilerplate compared to classes with Lombok. Importantly, Jackson (Spring's JSON library) supports records natively since Spring Boot 3.x, so serialization/deserialization works out of the box.

---

## 9. Observability & Production Readiness

### Q9.1 What does your custom HealthIndicator report and why those metrics?
**[Easy]**

It reports four things at `/actuator/health`: pendingJobs (queue depth — are we falling behind?), deadJobs (failure rate — are jobs consistently failing?), activeThreads (executor load — are we at capacity?), poolSize (total capacity — for context). These are the four metrics an on-call engineer needs to quickly assess system health. A monitoring tool like Prometheus would scrape this endpoint and alert if pendingJobs spikes or deadJobs grows.

### Q9.2 What is structured logging and how did you apply it?
**[Medium]**

Structured logging means log messages contain machine-parseable key-value pairs, not just free-form text. In my poller: `log.info("jobId={} status=SUCCESS type={}", job.getId(), job.getType())`. A log aggregator (ELK, Datadog) can index these fields and let you filter: "show me all logs where status=DEAD and type=EMAIL". Compare to unstructured: `log.info("Job " + id + " succeeded")` — harder to parse and filter. SLF4J's parameterized messages also avoid string concatenation when the log level is disabled.

### Q9.3 How would you add distributed tracing to this system?
**[Hard]**

Add Spring Cloud Sleuth (or Micrometer Tracing in Spring Boot 3.x) which auto-generates trace IDs and span IDs for each request. On job submission, store the trace ID in the job's payload or a dedicated column. When the poller picks up the job, inject the trace ID into the MDC (Mapped Diagnostic Context) so all logs for that job execution carry the original trace ID. This lets you follow a job from submission to completion across services in Jaeger or Zipkin.

### Q9.4 What metrics would you add for production monitoring?
**[Medium]**

Beyond the health indicator: (1) job_submitted_total (counter, by type) — submission rate, (2) job_completed_total (counter, by type and status) — success/failure rate, (3) job_processing_duration_seconds (histogram, by type) — execution time distribution, (4) job_queue_depth (gauge) — current pending count, (5) executor_queue_size (gauge) — thread pool queue depth. Expose via Micrometer + Prometheus endpoint. Set alerts: deadJobs > 0, pendingJobs > 1000, p99 processing time > 30s.

---

## 10. Testing

### Q10.1 Why did you use H2 instead of Testcontainers with PostgreSQL?
**[Medium]**

H2 is simpler and faster — no Docker required, instant startup, zero configuration. For this project where I'm not using Postgres-specific features (JSON operators, full-text search), H2 is sufficient. The tradeoff: H2 doesn't perfectly match Postgres behavior (different SQL dialects, missing JSONB operators). For a project relying on Postgres-specific features, I'd use Testcontainers to spin up a real Postgres instance in Docker for tests — slower but eliminates DB compatibility surprises.

### Q10.2 What is Awaitility and why did you need it?
**[Easy]**

Awaitility is a library for testing asynchronous code. My integration test submits a job and needs to wait for the poller (running on a separate thread) to process it. Without Awaitility, I'd use `Thread.sleep(10000)` — fragile, wastes time if the job finishes in 3s, flaky if it takes 11s. Awaitility polls a condition (`job.getStatus() == SUCCESS`) every 1 second for up to 15 seconds: `await().atMost(15, SECONDS).untilAsserted(...)`. It passes as soon as the condition is true — fast and reliable.

### Q10.3 How does @ActiveProfiles("test") work?
**[Easy]**

It tells Spring to activate the "test" profile for the test class. Spring loads `application.properties` (defaults) and then overlays `application-test.properties` on top — test-specific properties override defaults. In my case, the test profile overrides the datasource URL to H2, sets `ddl-auto=create-drop` (fresh schema per test run), and reduces the poll interval to 2 seconds for faster tests.

### Q10.4 What other tests would you add for production readiness?
**[Medium]**

(1) Retry test: submit a job with a type that has a handler that always throws → assert it reaches DEAD after 3 retries. (2) Concurrent processing test: submit 50 jobs → assert all reach SUCCESS and none are processed twice. (3) Invalid input tests: empty type, null payload, malformed JSON. (4) Retry endpoint test: create a DEAD job → POST /retry → assert status=PENDING and retryCount=0. (5) Controller unit tests with MockMvc and mocked service for fast feedback.

---

## 11. DevOps & Deployment

### Q11.1 Walk me through your Dockerfile. Why eclipse-temurin:17-jre-alpine?
**[Easy]**

`eclipse-temurin` is the official successor to AdoptOpenJDK — production-grade, well-maintained. `jre-alpine` (not jdk) because we only need to RUN Java, not compile — smaller image (~180MB vs ~400MB). Alpine Linux base keeps the image minimal, reducing attack surface and pull time. The Dockerfile copies the pre-built JAR and sets the entrypoint. For a production improvement, I'd add a multi-stage build: build stage with JDK + Maven, runtime stage with JRE only.

### Q11.2 Why does your docker-compose use depends_on with service_healthy?
**[Medium]**

`depends_on` alone only waits for the container to START, not for the service inside to be READY. PostgreSQL takes a few seconds after container start to accept connections. Without the healthcheck, the app container starts immediately, tries to connect, and fails. The `healthcheck` runs `pg_isready` every 5 seconds, and `condition: service_healthy` makes the app wait until Postgres is actually accepting connections. This prevents startup race conditions.

### Q11.3 How would you deploy this for high availability?
**[Medium]**

Run 3+ app instances behind a load balancer (for the REST API) all pointing to the same Postgres database. Each instance runs its own poller — optimistic locking handles deduplication. For the database: use a managed Postgres service (AWS RDS, GCP Cloud SQL) with automated backups, failover replicas, and connection pooling (PgBouncer). Use health checks on `/actuator/health` for load balancer routing and auto-restart on failure.

---

## 12. Scenario-Based Questions

### Q12.1 A job is taking 10 minutes. What happens to the system?
**[Medium]**

The job occupies one of the 5 worker threads for 10 minutes. Other jobs continue processing on the remaining 4 threads. The poller keeps fetching and dispatching new jobs. If all 5 threads are busy with slow jobs and the queue (capacity 100) fills up, CallerRunsPolicy kicks in — the poller thread runs the next job itself, temporarily pausing polling. The system slows down but doesn't crash or lose data. For production: add a job timeout (interrupt after N seconds) and a monitoring alert on long-running jobs.

### Q12.2 What if someone deploys a buggy handler that throws NullPointerException every time?
**[Easy]**

The exception is caught in `executeJob()`. The job goes through retry logic: retryCount increments from 0→1→2→3. On the 3rd failure, status becomes DEAD. The error is logged with structured fields: `jobId=... status=DEAD retry=3 error=NullPointerException`. The DEAD job appears in `GET /jobs/dead`. The operator inspects it, the developer fixes the handler, deploys, and the operator calls `POST /jobs/{id}/retry` to requeue it.

### Q12.3 Two instances start at the exact same time and poll simultaneously. What happens?
**[Medium]**

Both instances execute `fetchPendingJobs()` and get the same list of PENDING jobs. Both iterate through the list and call `markProcessing()` for each job. For each job, one instance's UPDATE succeeds (version matches), the other gets OptimisticLockException and skips. The result: each job is processed exactly once. Some jobs go to Instance A, others to Instance B — effectively random partitioning. No jobs are duplicated or lost.

### Q12.4 The database runs out of disk space. What happens?
**[Hard]**

New job submissions fail — `jobRepository.save()` throws a DataAccessException, which GlobalExceptionHandler catches and returns 500. The poller's `fetchPendingJobs()` (SELECT) may still work, but `markProcessing()` (UPDATE) and `markSuccess()`/`handleFailure()` (UPDATE) fail. Jobs get stuck in PROCESSING. Once disk space is freed, the system self-heals for new jobs, but stuck PROCESSING jobs need the cleanup mechanism discussed earlier (timeout-based reset to PENDING).

### Q12.5 A client submits 100,000 jobs in 1 minute. Does the system survive?
**[Hard]**

Yes, but with degradation. All 100K jobs are INSERTed into the jobs table (each submission is a simple INSERT — fast). The poller fetches 10 at a time every 5 seconds, so it processes ~120 jobs/minute with 1 instance. The backlog grows. Solutions: (1) Increase batch size and poll frequency. (2) Scale horizontally — 10 instances process ~1200/minute. (3) Increase executor pool size. (4) For burst handling, add rate limiting on the submission API to protect downstream systems. The system is slow but doesn't crash — bounded queue + CallerRunsPolicy prevents OOM.

---

## 13. Extension & Follow-up Questions

### Q13.1 How would you migrate from DB polling to Kafka?
**[Medium]**

Three changes: (1) Replace `POST /jobs` to publish a message to a Kafka topic instead of (or in addition to) the database. (2) Replace `JobPoller` with a `@KafkaListener` that consumes from the topic — Kafka handles partitioning and consumer group assignment. (3) Keep the jobs table as an audit log — write after successful processing. The `JobHandler` interface and `HandlerRegistry` stay completely unchanged — the Strategy Pattern decouples business logic from the delivery mechanism.

### Q13.2 How would you add job dependencies (Job B runs only after Job A completes)?
**[Hard]**

Add a `depends_on_job_id` UUID column (nullable) to the jobs table. Change the poller query to: `WHERE status = 'PENDING' AND (depends_on_job_id IS NULL OR depends_on_job_id IN (SELECT id FROM jobs WHERE status = 'SUCCESS'))`. This ensures dependent jobs only execute after their parent succeeds. For complex DAGs (A→B→C), you'd need a separate `job_dependencies` join table and a topological sort at submission time. This approaches workflow engine territory (Temporal, Airflow).

### Q13.3 How would you add job cancellation?
**[Easy]**

Add a CANCELLED value to JobStatus. Add endpoint `POST /jobs/{id}/cancel`. In the service: if status is PENDING, set to CANCELLED (it won't be polled). If status is PROCESSING, set a cancellation flag (the handler would need to check `job.getStatus()` periodically for cooperative cancellation). DEAD and SUCCESS jobs can't be cancelled. Add CANCELLED to the list of terminal states that the poller skips.

### Q13.4 How would you add rate limiting per job type?
**[Medium]**

Use a per-type semaphore or token bucket. In HandlerRegistry, maintain a `Map<String, Semaphore>` — e.g., EMAIL gets 3 permits (max 3 concurrent emails), REPORT gets 1 permit. Before executing, `semaphore.tryAcquire()` — if no permit available, re-queue the job (set back to PENDING). This prevents one job type from monopolizing all worker threads and protects rate-limited downstream APIs (e.g., email providers).

### Q13.5 How would you make this a multi-tenant system?
**[Hard]**

Add a `tenant_id` column to the jobs table. Index on `(tenant_id, status, created_at)`. Change the poller to fetch jobs across all tenants but apply fair-share scheduling — round-robin across tenants or weighted by plan tier. Add tenant context to structured logs and health indicators. For isolation: separate thread pools per tenant (noisy-neighbor protection) or separate database schemas per tenant (strongest isolation, highest operational cost).

---

## Quick-Fire Conceptual Questions

| # | Question | Answer |
|---|----------|--------|
| 1 | What is dependency injection? | A design pattern where an object's dependencies are provided externally (by Spring container) rather than created internally. Promotes loose coupling and testability. |
| 2 | What is a connection pool? | A cache of database connections (HikariCP in Spring Boot). Reuses connections instead of creating/destroying per query. Configured via `spring.datasource.hikari.*` properties. |
| 3 | What is the difference between @Controller and @RestController? | @RestController = @Controller + @ResponseBody. Every method return value is serialized to JSON automatically, no need for @ResponseBody on each method. |
| 4 | What is a DTO? | Data Transfer Object — a simple object that carries data between layers. Decouples API contract from internal domain model. I use Java Records for DTOs. |
| 5 | What is the difference between findById and getById in Spring Data? | findById returns Optional (hits DB immediately). getById (deprecated, now getReferenceById) returns a lazy proxy — throws on access if not found. Use findById. |
| 6 | What is @Transactional propagation? | Controls how transactions nest. Default REQUIRED: join existing transaction or create new. REQUIRES_NEW: always create new (suspends existing). My service methods use default REQUIRED. |
| 7 | What is the difference between checked and unchecked exceptions? | Checked (extends Exception): must be caught or declared. Unchecked (extends RuntimeException): no catch required. Spring @Transactional only rolls back on unchecked by default. |
| 8 | What is an index in a database? | A data structure (B-tree) that speeds up lookups on a column. I index `status` and `created_at` because the poller queries `WHERE status='PENDING' ORDER BY created_at`. Without indexes, it's a full table scan. |
| 9 | What is ACID? | Atomicity (all-or-nothing), Consistency (valid state after transaction), Isolation (concurrent transactions don't interfere), Durability (committed data survives crashes). My @Transactional methods guarantee ACID. |
| 10 | What is the CAP theorem? | In a distributed system, you can only guarantee 2 of 3: Consistency, Availability, Partition tolerance. My single-DB system is CP. Adding replicas introduces eventual consistency tradeoffs. |
