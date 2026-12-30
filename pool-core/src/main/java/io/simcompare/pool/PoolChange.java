package io.simcompare.pool;

/** Untrusted request. Presence of either queue field explicitly requests an unsupported operation. */
public record PoolChange(String poolId, int core, int max, Integer queueCapacity, String queueType) {
    public PoolChange(String poolId, int core, int max) {
        this(poolId, core, max, null, null);
    }

    public enum Status { APPLIED, NO_CHANGE, INVALID, UNKNOWN_POOL, CLOSED, ROLLED_BACK, ROLLBACK_FAILED }

    public record Sizes(int core, int max) {}

    public record Result(PoolChange request, Sizes before, Sizes actual, Status status, String reason) {}
}
