package com.insure.recovery.services;

import java.util.Random;
import java.util.concurrent.*;

public class ExternalCheckService implements AutoCloseable {
    public enum Result { APPROVED, TRANSIENT_FAIL, PERMANENT_FAIL, ESCALATED }

    private final ExecutorService pool = Executors.newCachedThreadPool();
    private final Random rnd = new Random();

    public Result callWithTimeout(int timeoutMs) throws TimeoutException, Exception {
        Future<Result> f = pool.submit(() -> {
            // simulate variable latency and outcomes
            try {
                long work = 100 + rnd.nextInt(900); // 0.1s-1s
                Thread.sleep(work);
            } catch (InterruptedException ignored) {}

            int p = rnd.nextInt(100);
            if (p < 65) return Result.APPROVED;
            else if (p < 80) return Result.TRANSIENT_FAIL;
            else if (p < 90) return Result.ESCALATED;
            else return Result.PERMANENT_FAIL;
        });

        try {
            return f.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException te) {
            f.cancel(true);
            throw te;
        } catch (ExecutionException ee) {
            throw new Exception(ee.getCause());
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new Exception("Interrupted");
        }
    }

    @Override public void close() { pool.shutdownNow(); }
}
