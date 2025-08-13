package com.insure.recovery.scheduler;

import com.insure.recovery.config.Config;
import com.insure.recovery.io.AuditLogger;
import com.insure.recovery.models.*;
import com.insure.recovery.services.ExternalCheckService;
import com.insure.recovery.state.StateStore;

import java.util.concurrent.TimeoutException;

public class Worker implements Runnable {
    private final Claim claim;
    private final PolicyQueue pq;
    private final Dispatcher dispatcher;

    // acquire shared singletons via holder to avoid passing many references around
    private static Holder holder;
    public static void initShared(Config cfg, StateStore state, AuditLogger logger, ExternalCheckService ext) {
        holder = new Holder(cfg, state, logger, ext);
    }

    private static class Holder {
        final Config cfg; final StateStore state; final AuditLogger logger; final ExternalCheckService external;
        Holder(Config c, StateStore s, AuditLogger l, ExternalCheckService e){ cfg=c; state=s; logger=l; external=e; }
    }

    public Worker(Claim claim, PolicyQueue pq, Dispatcher dispatcher) {
        this.claim = claim; this.pq = pq; this.dispatcher = dispatcher;
    }

    @Override
    public void run() {
        // idempotency at execution time too (in case duplicates bypass ingestion)
        if (holder.state.isFinished(claim.claimId)) {
            holder.logger.log(new ClaimEvent(claim.claimId, Thread.currentThread().getName(), ClaimStatus.QUEUED, ClaimStatus.DUPLICATE_SKIPPED, claim.getAttempts()));
            dispatcher.onWorkerResult(pq, claim, true);
            return;
        }

        ClaimStatus prev = ClaimStatus.QUEUED;
        holder.logger.log(new ClaimEvent(claim.claimId, Thread.currentThread().getName(), prev, ClaimStatus.IN_PROGRESS, claim.getAttempts()));
        prev = ClaimStatus.IN_PROGRESS;

        int attempt = claim.incrementAttempts();

        try {
            ExternalCheckService.Result res = holder.external.callWithTimeout(holder.cfg.externalTimeoutMs);
            switch (res) {
                case APPROVED -> {
                    holder.logger.log(new ClaimEvent(claim.claimId, Thread.currentThread().getName(), prev, ClaimStatus.APPROVED, attempt));
                    holder.state.recordFinal(claim.claimId, ClaimStatus.APPROVED, claim.claimAmount, claim.getAttempts());
                    done(true);
                }
                case ESCALATED -> {
                    holder.logger.log(new ClaimEvent(claim.claimId, Thread.currentThread().getName(), prev, ClaimStatus.ESCALATED, attempt));
                    holder.state.recordFinal(claim.claimId, ClaimStatus.ESCALATED, 0, claim.getAttempts());
                    done(true);
                }
                case PERMANENT_FAIL -> {
                    holder.logger.log(new ClaimEvent(claim.claimId, Thread.currentThread().getName(), prev, ClaimStatus.REJECTED, attempt));
                    holder.state.recordFinal(claim.claimId, ClaimStatus.REJECTED, 0, claim.getAttempts());
                    done(true);
                }
                case TRANSIENT_FAIL -> retry(prev, attempt, "transient failure");
            }
        } catch (TimeoutException te) {
            retry(prev, attempt, "timeout");
        } catch (Exception ex) {
            retry(prev, attempt, "exception:" + ex.getMessage());
        }
    }

    private void retry(ClaimStatus prev, int attempt, String reason) {
        if (attempt <= holder.cfg.retryLimit) {
            holder.logger.log(new ClaimEvent(claim.claimId, Thread.currentThread().getName(), prev, ClaimStatus.RETRYING, attempt));
            // Re-queue at HEAD of same policy, preserving order
            pq.enqueueHead(claim);
            done(false);
        } else {
            holder.logger.log(new ClaimEvent(claim.claimId, Thread.currentThread().getName(), prev, ClaimStatus.REJECTED, attempt));
            holder.state.recordFinal(claim.claimId, ClaimStatus.REJECTED, 0, claim.getAttempts());
            done(true);
        }
    }

    private void done(boolean finalDone) {
        holder.state.addEvent(new ClaimEvent(claim.claimId, Thread.currentThread().getName(),
                ClaimStatus.IN_PROGRESS, finalDone ? ClaimStatus.DONE : ClaimStatus.RETRYING, claim.getAttempts()));
        dispatcher.onWorkerResult(pq, claim, finalDone);
    }
}
