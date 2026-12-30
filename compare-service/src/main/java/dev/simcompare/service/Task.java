package dev.simcompare.service;

final class Task {
    enum State { READY, RESERVED, ACCEPTED, RUNNING, RETRY_WAIT, OK, FAILED, CANCELLED }
    final Experiment job;
    final Stage stage;
    final Sharding.Shard shard;
    final long eligible;
    int attempts;
    boolean retryPending;
    long notBefore;
    long refusedAt=-1, registeredAt=-1, consumedAt=-1, refusalSequence=-1;
    State state = State.READY;

    Task(Experiment job, Stage stage, Sharding.Shard shard, long eligible) {
        this.job=job;
        this.stage=stage;
        this.shard=shard;
        this.eligible=eligible;
    }

    String batch() { return job.spec.key().batch(); }
    Work describe(int attempt) {
        return new Work(job.spec.key(),stage,shard==null ? stage.name() : shard.id().label(),
                shard==null ? -1 : shard.id().slot(),attempt);
    }
}
