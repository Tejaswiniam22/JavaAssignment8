package com.insure.recovery.io;

import com.insure.recovery.models.*;

import java.io.BufferedReader;
import java.io.FileReader;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.function.Consumer;

public class CsvReader {
    // tolerant: supports both "2025-08-19 05:43:00" and "2025-08-19T05:43:00"
    private static final DateTimeFormatter[] F = new DateTimeFormatter[]{
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"),
            DateTimeFormatter.ISO_LOCAL_DATE_TIME
    };

    public void read(String path, Consumer<Claim> sink) throws Exception {
        try (BufferedReader br = new BufferedReader(new FileReader("/Users/TEJASWINIM/IdeaProjects/PendingInsuranceClaims/claims.csv"))) {
            String line; long seq = 0; boolean headerSkipped = false;
            while ((line = br.readLine()) != null) {
                if (!headerSkipped) { headerSkipped = true; continue; }
                if (line.trim().isEmpty()) continue;

                // Accept comma or tab separation
                String[] t = line.split("[,\\t]");
                if (t.length < 6) continue;

                String claimId = t[0].trim();
                String policy = t[1].trim();
                int amount = Integer.parseInt(t[2].trim());
                ClaimType type = ClaimType.valueOf(t[3].trim());
                String tsRaw = t[4].trim().replace('T', ' ');
                LocalDateTime ts = tryParse(tsRaw);
                PriorityFlag prio = PriorityFlag.valueOf(t[5].trim());

                sink.accept(new Claim(claimId, policy, amount, type, ts, prio, seq++));
            }
        }
    }

    private LocalDateTime tryParse(String s) {
        for (DateTimeFormatter fmt : F) {
            try { return LocalDateTime.parse(s, fmt); } catch (Exception ignored) {}
        }
        throw new IllegalArgumentException("Bad timestamp: " + s);
    }
}

