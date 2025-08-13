package com.insure.recovery.scheduler;

import com.insure.recovery.config.Config;
import com.insure.recovery.io.AuditLogger;
import com.insure.recovery.models.*;
import com.insure.recovery.monitoring.FraudMonitor;
import com.insure.recovery.monitoring.ThrottleController;
import com.insure.recovery.state.StateStore;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class Dispatcher implements AutoCloseable {
    private final Config cfg;
    private final StateStore state;
    private final AuditLogger logger;
    private final FraudMonitor fraud;
    private final ThrottleController throttle;
    private final Semaphore backlogCapacity; // bounds total queued claims
    private final Map<String, PolicyQueue> policyQueues = new ConcurrentHashMap<>();

    // ready lists (policy-level) by priority
    private final ConcurrentLinkedQueue<PolicyQueue> urgentReady = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<PolicyQueue> normalReady = new ConcurrentLinkedQueue<>();

    // worker pool
    private final ExecutorService workers;
    private final AtomicBoolean ingestClosed = new AtomicBoolean(false);
    private final AtomicInteger urgentStreak = new AtomicInteger(0);

    public Dispatcher(Config cfg, StateStore state, AuditLogger logger, FraudMonitor fraud, ThrottleController throttle) {
        this.cfg = cfg; this.state = state; this.logger = logger; this.fraud = fraud; this.throttle = throttle;
        this.backlogCapacity = new Semaphore(cfg.backlogCapacity);
        this.workers = Executors.newFixedThreadPool(cfg.workerCount, r -> {
            Thread t = new Thread(r);
            t.setName("worker-" + t.getId());
            return t;
        });
    }

    public void submitForIngestion(Claim c) throws InterruptedException {
        // throttle may pause intake safely
        throttle.acquireIntakePermit();

        // idempotency: de-dup at ingestion
        boolean firstTime = state.markSeenOnce(c.claimId);
        if (!firstTime) {
            // Already ingested before; don't enqueue again
            logger.log(new ClaimEvent(c.claimId, Thread.currentThread().getName(), ClaimStatus.NEW, ClaimStatus.DUPLICATE_SKIPPED, 0));
            return;
        }

        // bounded backlog
        backlogCapacity.acquire();

        fraud.onClaimSeen(c);

        PolicyQueue pq = policyQueues.computeIfAbsent(c.policyNumber, PolicyQueue::new);
        pq.enqueueTail(c);
        // place policy into appropriate ready queue if not already in-flight
        if (!pq.inFlight.get()) {
            if (pq.headPriorityOrNormal() == PriorityFlag.URGENT) urgentReady.offer(pq);
            else normalReady.offer(pq);
        }

        logger.log(new ClaimEvent(c.claimId, Thread.currentThread().getName(), ClaimStatus.NEW, ClaimStatus.QUEUED, 0));
        scheduleIfPossible();
    }

    private void scheduleIfPossible() {
        while (!workers.isShutdown()) {
            PolicyQueue pq = pickNextPolicy();
            if (pq == null) break;

            Claim head;
            synchronized (pq) {
                if (pq.inFlight.get()) { // double-check
                    continue;
                }
                head = pq.poll();
                if (head == null) {
                    continue;
                }
                pq.inFlight.set(true);
            }
            if (head.priority == PriorityFlag.URGENT) urgentStreak.incrementAndGet();
            else urgentStreak.set(0);

            workers.submit(new Worker(head, pq, this));
        }
    }

    private PolicyQueue pickNextPolicy() {
        // weighted priority: process up to cfg.urgentBatchBeforeNormal urgent-in-a-row, then allow one normal
        PolicyQueue pq = null;
        if (urgentStreak.get() < cfg.urgentBatchBeforeNormal) {
            pq = drainToNext(urgentReady);
            if (pq != null) return pq;
        }
        // Either we hit the batch limit or no urgent is present
        pq = drainToNext(normalReady);
        if (pq != null) return pq;
        // If normals empty, try urgents again
        return drainToNext(urgentReady);
    }

    private PolicyQueue drainToNext(ConcurrentLinkedQueue<PolicyQueue> q) {
        PolicyQueue pq;
        while ((pq = q.poll()) != null) {
            if (!pq.inFlight.get() && !pq.isEmpty()) return pq;
        }
        return null;
    }

    // callback from Worker on completion or retry
    public void onWorkerResult(PolicyQueue pq, Claim processedHead, boolean completedFinal) {
        // release backlog slot only when claim is finally finished (approved/esc/rejected)
        if (completedFinal) {
            backlogCapacity.release();
        } else {
            // Retry path: head was re-inserted at policy head already
        }

        synchronized (pq) {
            pq.inFlight.set(false);
            // if more claims pending, re-enqueue policy to proper ready list based on new head priority
            if (!pq.isEmpty()) {
                if (pq.headPriorityOrNormal() == PriorityFlag.URGENT) urgentReady.offer(pq);
                else normalReady.offer(pq);
            }
        }
        scheduleIfPossible();

        // when ingest is closed and all queues are empty and none in-flight -> could shutdown workers
        if (ingestClosed.get() && allDrained()) {
            workers.shutdown();
        }
    }

    private boolean allDrained() {
        for (PolicyQueue pq : policyQueues.values()) {
            if (pq.inFlight.get() || !pq.isEmpty()) return false;
        }
        return true;
    }

    public void closeIngestion() {
        ingestClosed.set(true);
        if (allDrained()) workers.shutdown();
    }

    public void awaitCompletion() throws InterruptedException {
        workers.awaitTermination(365, TimeUnit.DAYS);
    }

    @Override public void close() { workers.shutdownNow(); }
}

