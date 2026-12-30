package io.simcompare.pool;

/** Values reported by the JDK are snapshots, never used as the business ledger. */
public record PoolView(String poolId, int core, int max, int poolSize, int active, int queued,
                       int capacity, int remaining, long rejected, boolean shutdown, boolean terminated) {}
