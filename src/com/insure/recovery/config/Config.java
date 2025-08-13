package com.insure.recovery.config;

import java.io.FileInputStream;
import java.io.IOException;
import java.util.Properties;

public class Config {
    public final int workerCount;
    public final int backlogCapacity;
    public final int externalTimeoutMs;
    public final int retryLimit;
    public final int suspiciousWindowSeconds;
    public final int suspiciousThreshold;
    public final int throttlePauseMs;
    public final int urgentBatchBeforeNormal;
    public final String inputCsv;
    public final String auditLogPath;
    public final String summaryPath;

    public Config(Properties p) {
        this.workerCount = Integer.parseInt(p.getProperty("workerCount","8"));
        this.backlogCapacity = Integer.parseInt(p.getProperty("backlogCapacity","100"));
        this.externalTimeoutMs = Integer.parseInt(p.getProperty("externalTimeoutMs","1200"));
        this.retryLimit = Integer.parseInt(p.getProperty("retryLimit","3"));
        this.suspiciousWindowSeconds = Integer.parseInt(p.getProperty("suspiciousWindowSeconds","30"));
        this.suspiciousThreshold = Integer.parseInt(p.getProperty("suspiciousThreshold","5"));
        this.throttlePauseMs = Integer.parseInt(p.getProperty("throttlePauseMs","2000"));
        this.urgentBatchBeforeNormal = Integer.parseInt(p.getProperty("urgentBatchBeforeNormal","5"));
        this.inputCsv = p.getProperty("inputCsv","claims.csv");
        this.auditLogPath = p.getProperty("auditLogPath","audit.log");
        this.summaryPath = p.getProperty("summaryPath","summary.txt");
    }

    public static Config fromFileOrDefaults(String path) {
        Properties props = new Properties();
        if (path != null) {
            try (FileInputStream fis = new FileInputStream(path)) {
                props.load(fis);
            } catch (IOException ignored) {}
        }
        return new Config(props);
    }
}
