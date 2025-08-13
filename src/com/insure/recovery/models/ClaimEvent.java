package com.insure.recovery.models;

import java.time.Instant;

public class ClaimEvent {
    public final Instant at = Instant.now();
    public final String claimId;
    public final String thread;
    public final ClaimStatus from;
    public final ClaimStatus to;
    public final int attempt;

    public ClaimEvent(String claimId, String thread, ClaimStatus from, ClaimStatus to, int attempt) {
        this.claimId = claimId;
        this.thread = thread;
        this.from = from;
        this.to = to;
        this.attempt = attempt;
    }
}

