package com.insure.recovery.models;

import java.time.LocalDateTime;
import java.util.concurrent.atomic.AtomicInteger;

public class Claim {
    public final String claimId;
    public final String policyNumber;
    public final int claimAmount;
    public final ClaimType claimType;
    public final LocalDateTime timestamp;
    public final PriorityFlag priority;
    // sequence ensures CSV order within policy
    public final long csvSequence;
    // attempts for metrics
    private final AtomicInteger attempts = new AtomicInteger(0);

    public Claim(String claimId, String policyNumber, int claimAmount, ClaimType type,
                 LocalDateTime ts, PriorityFlag prio, long csvSequence) {
        this.claimId = claimId;
        this.policyNumber = policyNumber;
        this.claimAmount = claimAmount;
        this.claimType = type;
        this.timestamp = ts;
        this.priority = prio;
        this.csvSequence = csvSequence;
    }

    public int incrementAttempts() { return attempts.incrementAndGet(); }
    public int getAttempts() { return attempts.get(); }

    public boolean isSuspicious() {
        return claimType == ClaimType.Accident && claimAmount >= 400_000;
    }
}

