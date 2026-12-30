package io.simcompare.pool;

/** Test class path only. */
public final class BindingProbe {
    private BindingProbe() {}
    public static boolean unbound(ManagedExecutor executor) { return executor.owner()==null; }
}
