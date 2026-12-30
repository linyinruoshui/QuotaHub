package dev.simcompare.service;

import java.util.HashMap;
import java.util.Map;

/** Serialized by a single owner. One claim per reservation, not one claim per logical slot. */
final class Credits {
    private final int total,perBatch;
    private final Map<String,Integer> counts=new HashMap<>();
    private int inUse;
    private long reserved,released;
    Credits(int total,int perBatch) {
        if (total<perBatch || perBatch<1) throw new IllegalArgumentException("credit limits");
        this.total=total; this.perBatch=perBatch;
    }
    boolean available(String group) { return inUse<total && held(group)<perBatch; }
    int held(String group) { return counts.getOrDefault(group,0); }
    int claim(String group) {
        if (!available(group)) throw new IllegalStateException("Credit exceeded");
        counts.merge(group,1,Integer::sum);
        reserved++;
        return ++inUse;
    }
    int release(String group) {
        int n=held(group);
        if (n<=0 || inUse<=0) throw new IllegalStateException("Double release");
        if (n==1) counts.remove(group);
        else counts.put(group,n-1);
        released++;
        return --inUse;
    }
    int used() { return inUse; }
    long reserved() { return reserved; }
    long released() { return released; }
    boolean empty() { return inUse==0 && counts.isEmpty() && reserved==released; }
}
