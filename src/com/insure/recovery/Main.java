package com.insure.recovery;

import com.insure.recovery.config.Config;
import com.insure.recovery.io.AuditLogger;
import com.insure.recovery.io.CsvReader;
import com.insure.recovery.monitoring.FraudMonitor;
import com.insure.recovery.monitoring.ThrottleController;
import com.insure.recovery.scheduler.Dispatcher;
import com.insure.recovery.scheduler.Worker;
import com.insure.recovery.services.ExternalCheckService;
import com.insure.recovery.state.StateStore;

import java.io.FileWriter;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicBoolean;

public class Main {
    public static void main(String[] args) throws Exception {
        String configPath = (args.length > 0) ? args[0] : null;
        Config cfg = Config.fromFileOrDefaults(configPath);

        Instant start = Instant.now();
        StateStore state = new StateStore();
        ThrottleController throttle = new ThrottleController();
        try (AuditLogger audit = new AuditLogger(cfg.auditLogPath);
             FraudMonitor fraud = new FraudMonitor(cfg.suspiciousWindowSeconds, cfg.suspiciousThreshold, cfg.throttlePauseMs, throttle);
             ExternalCheckService external = new ExternalCheckService()) {

            Dispatcher dispatcher = new Dispatcher(cfg, state, audit, fraud, throttle);
            Worker.initShared(cfg, state, audit, external);

            AtomicBoolean shutdown = new AtomicBoolean(false);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                if (shutdown.compareAndSet(false, true)) {
                    System.out.println("\n[SHUTDOWN] graceful stop requested");
                    dispatcher.closeIngestion();
                    try { dispatcher.awaitCompletion(); } catch (InterruptedException ignored) {}
                    try {
                        writeSummary(cfg, state, start);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
            }));

            // INGEST
            CsvReader reader = new CsvReader();
            reader.read(cfg.inputCsv, c -> {
                try { dispatcher.submitForIngestion(c); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            });

            // CLOSE ingestion & wait
            dispatcher.closeIngestion();
            dispatcher.awaitCompletion();

            // write summary
            writeSummary(cfg, state, start);
        }
    }

    private static void writeSummary(Config cfg, StateStore state, Instant start) throws Exception {
        Instant end = Instant.now();
        long unique = state.uniqueCount();
        long approved = state.totalApproved.get();
        long escalated = state.totalEscalated.get();
        long rejected = state.totalRejected.get();
        long suspicious = state.suspiciousCount.get(); // increment here if you also want to track; FraudMonitor prints live
        long paid = state.totalPaid.get();
        double avgAttempts = unique == 0 ? 0.0 : (state.totalAttemptsAcrossClaims.get() * 1.0) / unique;
        long wallMs = Duration.between(start, end).toMillis();

        try (FileWriter fw = new FileWriter(cfg.summaryPath, false)) {
            fw.write("Total unique claims processed: " + unique + "\n");
            fw.write("Approved: " + approved + "\n");
            fw.write("Escalated: " + escalated + "\n");
            fw.write("Rejected: " + rejected + "\n");
            fw.write("Suspicious detected: " + suspicious + "\n");
            fw.write("Total amount paid: " + paid + "\n");
            fw.write("Average attempts per claim: " + String.format("%.2f", avgAttempts) + "\n");
            fw.write("Total wall-clock ms: " + wallMs + "\n");
        }
        System.out.println("[SUMMARY] written -> " + cfg.summaryPath);
    }
}
