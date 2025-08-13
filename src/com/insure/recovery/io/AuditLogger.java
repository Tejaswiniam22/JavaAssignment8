package com.insure.recovery.io;

import com.insure.recovery.models.ClaimEvent;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;

public class AuditLogger implements AutoCloseable {
    private final BlockingQueue<String> queue = new ArrayBlockingQueue<>(2048);
    private final Thread writerThread;
    private volatile boolean running = true;

    public AuditLogger(String path) throws IOException {
        BufferedWriter writer = new BufferedWriter(new FileWriter(path, true));
        writerThread = new Thread(() -> {
            try (writer) {
                while (running || !queue.isEmpty()) {
                    String line = queue.poll();
                    if (line == null) {
                        Thread.sleep(5);
                        continue;
                    }
                    writer.write(line);
                    writer.newLine();
                }
            } catch (Exception ignored) {}
        }, "audit-writer");
        writerThread.setDaemon(true);
        writerThread.start();
    }

    public void log(ClaimEvent e) {
        DateTimeFormatter f = DateTimeFormatter.ISO_INSTANT;
        String line = String.format("%s | claim=%s | thread=%s | %s -> %s | attempt=%d",
                f.format(e.at), e.claimId, e.thread, e.from, e.to, e.attempt);
        // single offer ensures atomic per-event line, no interleaving
        queue.offer(line);
    }

    @Override
    public void close() {
        running = false;
        try { writerThread.join(1000); } catch (InterruptedException ignored) {}
    }
}

