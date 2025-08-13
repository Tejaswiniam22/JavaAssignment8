package com.insure.recovery.monitoring;

import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

public class ThrottleController {
    private final Semaphore intakePermits = new Semaphore(1); // 1 = intake open, 0 = paused
    private final AtomicBoolean paused = new AtomicBoolean(false);

    public void acquireIntakePermit() throws InterruptedException {
        intakePermits.acquire();
        intakePermits.release();
    }

    public void pauseIntake(long pauseMillis) {
        if (paused.compareAndSet(false, true)) {
            try {
                intakePermits.acquire(); // block intake path
                Thread.sleep(pauseMillis);
            } catch (InterruptedException ignored) {
            } finally {
                intakePermits.release();
                paused.set(false);
            }
        }
    }
}
