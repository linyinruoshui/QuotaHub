package dev.simcompare.service;

import java.util.ArrayDeque;
import java.util.LinkedHashMap;

/** Input estimates are checked before insertion. One smaller head may pass a blocked head;
 * it then gets the next available byte window, even while more batches arrive. */
final class AdmissionRing {
    private final LinkedHashMap<String, ArrayDeque<BatchPlan.Job>> ring = new LinkedHashMap<>();
    private String reserved;

    void add(BatchPlan.Job job) {
        ring.computeIfAbsent(job.key().batch(), ignored -> new ArrayDeque<>()).add(job);
    }

    boolean isEmpty() { return ring.isEmpty(); }

    BatchPlan.Job poll(long available) {
        if (reserved != null) {
            if (ring.get(reserved).getFirst().bytes() > available) return null;
            String batch = reserved;
            reserved = null;
            return take(batch);
        }
        String skipped = null;
        for (var entry : ring.entrySet()) {
            if (entry.getValue().getFirst().bytes() <= available) {
                reserved = skipped;
                return take(entry.getKey());
            }
            if (skipped == null) skipped = entry.getKey();
        }
        return null;
    }

    BatchPlan.Job removeFirst() { return take(ring.firstEntry().getKey()); }

    private BatchPlan.Job take(String batch) {
        var queue = ring.remove(batch);
        var item = queue.removeFirst();
        if (!queue.isEmpty()) ring.put(batch, queue);
        return item;
    }
}
