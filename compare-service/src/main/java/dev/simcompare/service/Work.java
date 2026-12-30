package dev.simcompare.service;

import dev.simcompare.service.BatchPlan.Key;

/** Immutable identity at the worker boundary. Attempt numbers change only on a new execute call. */
record Work(Key key, Stage stage, String taskId, int slot, int attempt) {
    String pool() { return stage.pool; }
    String batch() { return key.batch(); }
    String prefix() {
        return key.batch()+","+key.experiment()+","+stage+","+taskId+","+attempt+","+pool();
    }
}
