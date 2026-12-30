package dev.simcompare.service;

import dev.simcompare.alignment.Aligner;
import dev.simcompare.domain.AlignedPoint;
import dev.simcompare.domain.AlignmentSnapshot;
import dev.simcompare.domain.PointKey;
import dev.simcompare.input.CsvInput.Series;
import dev.simcompare.service.BatchPlan.Key;

import java.math.BigDecimal;
import java.util.*;

/** Sparse indexes are built once. Only an executing shard materializes its own two slices. */
final class Sharding {
    private Sharding() {}

    record Inputs(Series reference, Series simulation) {}
    record Identity(Key job, String channel, int ordinal, int slot) {
        String label() { return "s"+slot+"-"+channel+"-"+ordinal; }
    }
    record Shard(Identity id, List<Long> frames) {
        Shard {
            frames = List.copyOf(frames);
            if (frames.isEmpty()) throw new IllegalArgumentException("Empty shard");
        }
    }
    record Part(Identity id, List<AlignedPoint> points) {
        Part { points = List.copyOf(points); }
    }

    static List<Shard> plan(Key job, Inputs data, int size) {
        Limits.shardSize(size);
        var ref = data.reference.channels();
        var sim = data.simulation.channels();
        var names = new TreeSet<>(ref.keySet());
        names.addAll(sim.keySet());
        var plan = new ArrayList<Shard>();
        for (String name : names) {
            var keys = new TreeSet<>(ref.getOrDefault(name,Map.of()).keySet());
            keys.addAll(sim.getOrDefault(name,Map.of()).keySet());
            var sorted = new ArrayList<>(keys);
            for (int offset=0, n=0; offset<sorted.size(); offset+=size,n++) {
                Identity id = new Identity(job,name,n,plan.size());
                plan.add(new Shard(id, sorted.subList(offset, Math.min(sorted.size(),offset+size))));
            }
        }
        if (plan.isEmpty()) throw new IllegalArgumentException("[EMPTY] reference and simulation contain no data");
        return List.copyOf(plan);
    }

    static Part align(Shard shard, Inputs data) {
        String name = shard.id.channel;
        var a = slice(data.reference.channels().get(name),shard.frames);
        var b = slice(data.simulation.channels().get(name),shard.frames);
        return new Part(shard.id,Aligner.alignChannel(name,a,b));
    }

    private static Map<Long,BigDecimal> slice(Map<Long,BigDecimal> all, List<Long> frames) {
        if (all==null) return Map.of();
        var selected = new HashMap<Long,BigDecimal>();
        for (Long key : frames) {
            BigDecimal value = all.get(key);
            if (value!=null) selected.put(key,value);
        }
        return selected;
    }

    static final class Ledger {
        private final List<Shard> plan;
        private final Part[] parts;
        private int received;

        Ledger(List<Shard> shards) {
            plan = List.copyOf(shards);
            if (plan.isEmpty()) throw new IllegalArgumentException("No shards");
            parts = new Part[plan.size()];
            for (int i=0;i<parts.length;i++) {
                var identity = plan.get(i).id;
                if (identity.slot!=i || !identity.job.equals(plan.getFirst().id.job)) {
                    throw new IllegalArgumentException("Inconsistent plan identity");
                }
            }
        }

        int received() { return received; }
        boolean complete() { return received==parts.length; }

        void accept(int slot, Part part) {
            if (slot<0 || slot>=parts.length || !plan.get(slot).id.equals(part.id)) {
                throw new IllegalStateException("Unexpected shard identity " + part.id);
            }
            if (parts[slot]!=null) throw new IllegalStateException("Duplicate shard " + slot);
            var shard = plan.get(slot);
            if (part.points.size()!=shard.frames.size()) throw new IllegalStateException("Wrong shard length");
            for (int n=0;n<shard.frames.size();n++) {
                var key = new PointKey(shard.id.channel,shard.frames.get(n));
                if (!part.points.get(n).key().equals(key)) throw new IllegalStateException("Wrong shard key " + key);
            }
            parts[slot] = part;
            received++;
        }

        AlignmentSnapshot merge(Inputs data) {
            if (!complete()) throw new IllegalStateException("Incomplete ledger " + received + "/" + parts.length);
            var points = new ArrayList<AlignedPoint>();
            for (var expected : plan) {
                var part = parts[expected.id.slot];
                if (part == null || !expected.id.equals(part.id)) throw new IllegalStateException("Shard mismatch");
                String channel = expected.id.channel;
                var a = data.reference.channels().getOrDefault(channel,Map.of());
                var b = data.simulation.channels().getOrDefault(channel,Map.of());
                for (var point : part.points) {
                    long frame = point.key().frame();
                    if (!Objects.equals(point.reference(),a.get(frame)) || !Objects.equals(point.simulation(),b.get(frame))) {
                        throw new IllegalStateException("Values do not match shard " + point.key());
                    }
                    points.add(point);
                }
            }
            return new AlignmentSnapshot(points);
        }
    }
}
