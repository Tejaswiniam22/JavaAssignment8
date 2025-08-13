package com.insure.recovery.state;

import com.insure.recovery.models.ClaimEvent;
import com.insure.recovery.models.ClaimStatus;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

public class StateStore {
    // idempotency: once a final status is recorded, don't process again
    private final Set<String> finished = ConcurrentHashMap.newKeySet();
    private final Map<String, ClaimStatus> finalStatus = new ConcurrentHashMap<>();
    private final Map<String, Queue<ClaimEvent>> history = new ConcurrentHashMap<>();
    private final Set<String> seenIds = ConcurrentHashMap.newKeySet();

    // summary counters
    public final AtomicLong totalApproved = new AtomicLong();
    public final AtomicLong totalEscalated = new AtomicLong();
    public final AtomicLong totalRejected = new AtomicLong();
    public final AtomicLong totalPaid = new AtomicLong();
    public final AtomicLong suspiciousCount = new AtomicLong();
    public final AtomicLong totalAttemptsAcrossClaims = new AtomicLong();

    public boolean markSeenOnce(String id) {
        return seenIds.add(id);
    }

    public boolean isFinished(String id) {
        return finished.contains(id);
    }

    public void recordFinal(String id, ClaimStatus status, long paid, int attempts) {
        if (finished.add(id)) {
            finalStatus.put(id, status);
            totalAttemptsAcrossClaims.addAndGet(attempts);
            if (status == ClaimStatus.APPROVED) {
                totalApproved.incrementAndGet();
                totalPaid.addAndGet(paid);
            } else if (status == ClaimStatus.ESCALATED) {
                totalEscalated.incrementAndGet();
            } else if (status == ClaimStatus.REJECTED) {
                totalRejected.incrementAndGet();
            }
        }
    }

    public void addEvent(ClaimEvent e) {
        history.computeIfAbsent(e.claimId, k -> new ConcurrentLinkedQueue<>()).add(e);
    }

    public long uniqueCount() { return finalStatus.size(); }
    public Map<String, Queue<ClaimEvent>> getHistory() { return history; }
}
