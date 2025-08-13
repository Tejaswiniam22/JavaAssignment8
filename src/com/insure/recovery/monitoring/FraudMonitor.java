package com.insure.recovery.monitoring;

import com.insure.recovery.models.Claim;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.atomic.AtomicBoolean;

public class FraudMonitor implements AutoCloseable {
    private final Deque<Instant> suspiciousTimestamps = new ArrayDeque<>();
    private final int windowSeconds;
    private final int threshold;
    private final long pauseMs;
    private final ThrottleController throttle;
    private final Thread monitor;
    private volatile boolean running = true;

    public FraudMonitor(int windowSeconds, int threshold, long pauseMs, ThrottleController throttle) {
        this.windowSeconds = windowSeconds;
        this.threshold = threshold;
        this.pauseMs = pauseMs;
        this.throttle = throttle;

        monitor = new Thread(this::loop, "fraud-monitor");
        monitor.setDaemon(true);
        monitor.start();
    }

    private void loop() {
        while (running) {
            try { Thread.sleep(200); } catch (InterruptedException ignored) {}
            evictOld();
            if (suspiciousTimestamps.size() > threshold) {
                System.out.println("[FRAUD] burst detected: " + suspiciousTimestamps.size() + " in window -> THROTTLE");
                throttle.pauseIntake(pauseMs);
                suspiciousTimestamps.clear(); // simulate investigation cleared window
            }
        }
    }

    private void evictOld() {
        Instant cutoff = Instant.now().minusSeconds(windowSeconds);
        while (!suspiciousTimestamps.isEmpty() && suspiciousTimestamps.peekFirst().isBefore(cutoff)) {
            suspiciousTimestamps.pollFirst();
        }
    }

    public void onClaimSeen(Claim c) {
        if (c.isSuspicious()) {
            System.out.printf("[SUSPICIOUS] %s policy=%s amount=%d type=%s%n",
                    c.claimId, c.policyNumber, c.claimAmount, c.claimType);
            suspiciousTimestamps.addLast(Instant.now());
        }
    }

    @Override public void close() { running = false; }
}

