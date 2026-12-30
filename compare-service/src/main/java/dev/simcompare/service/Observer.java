package dev.simcompare.service;

import io.simcompare.pool.ManagedExecutor;

/** Optional diagnostics. Normal service operation uses the no-op implementation. */
interface Observer {
    Observer NONE = new Observer() {};
    default void event(Trace.Event event) {}
    default void prepared(Work work,ManagedExecutor executor) throws Exception {}
    default void retired() {}
    default void starting(Work work, ManagedExecutor executor) throws Exception {}
}
