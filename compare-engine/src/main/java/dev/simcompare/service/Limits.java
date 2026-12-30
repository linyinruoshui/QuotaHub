package dev.simcompare.service;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** All counts are hard bounds. Bytes refer to raw input sizes, not heap usage. */
@ConfigurationProperties("simcompare.scheduler")
public record Limits(int ioGlobal, int ioPerBatch, int computeGlobal, int computePerBatch,
                     int maxRows, int activeJobs, long pairBytes, long activeBytes,
                     int attempts, Duration retryBase, Duration retryCap, Duration drainTimeout) {
    public Limits {
        check(ioPerBatch > 0 && ioPerBatch <= ioGlobal && ioGlobal <= 1024, "io limits");
        check(computePerBatch > 0 && computePerBatch <= computeGlobal && computeGlobal <= 1024, "compute limits");
        check(maxRows > 0 && maxRows <= 10000 && activeJobs > 0 && activeJobs <= maxRows, "admissions");
        check(pairBytes > 0 && activeBytes > 0 && pairBytes <= 64L<<20 && activeBytes <= 256L<<20, "bytes");
        check(attempts >= 1 && attempts <= 100, "attempts");
        check(retryBase.isPositive() && retryBase.compareTo(retryCap)<=0 && retryCap.compareTo(Duration.ofSeconds(10))<=0,
                "retry delays");
        check(drainTimeout.isPositive() && drainTimeout.compareTo(Duration.ofHours(2))<=0, "drain timeout");
    }

    private static void check(boolean ok, String name) {
        if (!ok) throw new IllegalArgumentException("Invalid scheduler " + name);
    }

    public static int shardSize(int value) {
        check(value >= 1 && value <= 100_000, "shard-keys (1..100000)");
        return value;
    }

    public long delay(int failedAttempt) {
        return Math.min(retryCap.toNanos(),retryBase.toNanos() * (1L<<Math.min(failedAttempt-1,20)));
    }
}
