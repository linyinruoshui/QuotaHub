package io.simcompare.pool;

import java.time.Duration;
import java.util.Objects;

public record PoolSpec(String poolId, int core, int max, Duration keepAlive, int queueCapacity,
                       String threadNamePrefix, Duration shutdownTimeout) {
    public static final int THREAD_LIMIT = 256;
    public static final int CAPACITY_LIMIT = 100_000;

    public PoolSpec {
        if (poolId == null || !poolId.matches("[A-Za-z0-9_-]{1,64}")) {
            throw new IllegalArgumentException("Invalid pool id " + poolId);
        }
        if (threadNamePrefix == null || !threadNamePrefix.matches("[A-Za-z0-9_-]{1,64}")) {
            throw new IllegalArgumentException("Invalid thread prefix for " + poolId);
        }
        validateSizes(core, max);
        if (queueCapacity < 1 || queueCapacity > CAPACITY_LIMIT) {
            throw new IllegalArgumentException("Queue capacity must be between 1 and " + CAPACITY_LIMIT);
        }
        if (Objects.requireNonNull(keepAlive).isNegative() || keepAlive.compareTo(Duration.ofDays(1)) > 0) {
            throw new IllegalArgumentException("keepAlive outside [0,1d]");
        }
        if (!Objects.requireNonNull(shutdownTimeout).isPositive()
                || shutdownTimeout.compareTo(Duration.ofMinutes(10)) > 0) {
            throw new IllegalArgumentException("shutdownTimeout outside (0,10m]");
        }
    }

    public static void validateSizes(int core, int max) {
        if (core < 0 || core > max || max < 1 || max > THREAD_LIMIT) {
            throw new IllegalArgumentException("Expected 0 <= core <= max, max in [1," + THREAD_LIMIT + "]");
        }
    }
}
