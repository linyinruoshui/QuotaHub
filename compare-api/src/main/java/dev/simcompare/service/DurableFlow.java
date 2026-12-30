package dev.simcompare.service;

import dev.simcompare.domain.AlignmentSnapshot;
import dev.simcompare.domain.Report;
import dev.simcompare.input.Fields;
import dev.simcompare.persistence.*;
import dev.simcompare.persistence.Work.*;
import dev.simcompare.scoring.Scorer;
import dev.simcompare.storage.SnapshotStore;

import java.io.IOException;
import java.util.*;
import java.util.function.BiConsumer;

/** One admitted lease. Only the owner advances the mutable state; each stage sees stable inputs. */
final class DurableFlow implements Pipeline {
    static final int WINDOW=12;
    private final Lease l;
    private final ObjectStore files;
    private final Attempts attempts;
    private final Publications publications;
    private final Checkpoints hooks;

    private record Read(Sharding.Inputs inputs,List<Slot> old) {}
    private record Prepared(Plan plan,List<Sharding.Shard> shards) {}
    private record Computed(Ticket source,Sharding.Part part,byte[] serialized) {}
    record Flushed(List<Slice> slices) {}
    private record Saved(String snapshot,String report,ObjectStore.WrittenSnapshot data) {}

    private Read read;
    private Prepared prepared;
    private Sharding.Ledger ledger;
    private int cursor,outstanding;
    private final ArrayDeque<Computed> pending=new ArrayDeque<>();
    private List<Computed> writing=List.of();
    private AlignmentSnapshot merged;
    private String snapshotId,reportId;
    private SnapshotStore.Verified verified;
    private Report score;

    DurableFlow(Lease l,ObjectStore files,Attempts attempts,Publications publications,Checkpoints hooks) {
        this.l=l; this.files=files; this.attempts=attempts; this.publications=publications; this.hooks=hooks;
        if (l.snapshot()!=null) { snapshotId=l.snapshot().id(); reportId=l.report(); }
    }
    @Override public String first() { return l.snapshot()==null?"READ":"RESTORE"; }

    private ObjectStore.Namespace scope(Ticket t) { return new ObjectStore.Namespace(l.id(),l.epoch(),t.id()); }
    private static ObjectRef ref(ObjectStore.Artifact a) { return new ObjectRef(a.key(),a.digest(),a.size()); }

    @Override public Object execute(Ticket t) throws Exception {
        return switch (t.stage()) {
            case "READ" -> {
                hooks.input(l);
                if (l.ref()==null || l.sim()==null || l.bytes()!=Math.addExact(l.ref().bytes(),l.sim().bytes()))
                    throw new Integrity("input metadata");
                var inputs=new Sharding.Inputs(files.input(l.ref(),"ref"),files.input(l.sim(),"sim"));
                long count=inputs.reference().channels().values().stream().mapToLong(Map::size).sum()
                        +inputs.simulation().channels().values().stream().mapToLong(Map::size).sum();
                if (count>60000) throw new IllegalArgumentException("Record limit");
                yield new Read(inputs,publications.slots(l));
            }
            case "PLAN" -> {
                var shards=Sharding.plan(new BatchPlan.Key(l.batch(),l.name()),read.inputs,l.k());
                yield new Prepared(PlanIdentity.seal(l,shards,read.old),shards);
            }
            case "RESTORE_PARTS" -> restoreParts();
            case "ALIGN" -> {
                var part=Sharding.align(prepared.shards.get(t.slot()),read.inputs);
                yield new Computed(t,part,PartCodec.encode(prepared.plan.hash(),part));
            }
            case "FLUSH" -> {
                var slices=new ArrayList<Slice>();
                for (var computed:writing) {
                    var source=computed.source;
                    var file=files.writePart(scope(source),computed.serialized);
                    slices.add(new Slice(source,prepared.plan.slots().get(source.slot()).framesHash(),ref(file)));
                    hooks.hit("PART_WRITTEN",l.id(),source.id(),source.slot());
                }
                yield new Flushed(List.copyOf(slices));
            }
            case "MERGE" -> {
                try { yield ledger.merge(read.inputs); }
                catch (IllegalStateException mismatch) { throw new Integrity("merge"); }
            }
            case "SNAPSHOT" -> new Saved(Model.id("s"),Model.id("r"),
                    files.snapshot(scope(t),merged,l.ref().sha(),l.sim().sha()));
            case "RESTORE" -> files.load(l.snapshot());
            case "SCORE" -> Scorer.score(verified.snapshot(),Fields.tolerance(l.tolerance()));
            case "REPORT" -> files.report(scope(t),verified,score);
            default -> throw new IllegalStateException("stage "+t.stage());
        };
    }

    private Sharding.Ledger restoreParts() throws IOException {
        var old=new Sharding.Ledger(prepared.shards);
        for (Slot s:prepared.plan.slots()) {
            if (s.winner()==null) continue;
            if (Thread.currentThread().isInterrupted()) throw new java.io.InterruptedIOException();
            var part=PartCodec.decode(prepared.plan.hash(),prepared.shards.get(s.index()),files.part(s.key(),s.sha()));
            try { old.accept(s.index(),part); }
            catch (IllegalStateException invalid) { throw new Integrity("invalid recovered shard"); }
        }
        return old;
    }

    @Override public void commit(Ticket t,Object result) {
        switch (t.stage()) {
            case "PLAN" -> publications.seal(t,((Prepared)result).plan);
            case "FLUSH" -> {
                var slices=((Flushed)result).slices;
                publications.flush(t,prepared.plan.hash(),slices);
                hooks.flushed(t,prepared.plan.hash(),slices);
            }
            case "MERGE" -> publications.merged(t,prepared.plan);
            case "SNAPSHOT" -> {
                var object=(Saved)result;
                publications.snapshot(t,object.snapshot,object.report,ref(object.data.artifact()));
            }
            case "REPORT" -> {
                var object=ref((ObjectStore.Artifact)result);
                publications.report(t,reportId,snapshotId,object);
                hooks.reported(t,reportId,snapshotId,object);
            }
            default -> attempts.ok(t);
        }
    }

    @Override public boolean confirmed(Ticket t,Object result) {
        if (result instanceof Flushed f) {
            if (!publications.confirmed(t,null)) return false;
            for (var slice:f.slices)
                if (!publications.confirmed(slice.source(),slice.object())) return false;
            return true;
        }
        return publications.confirmed(t,switch (result) {
            case Saved value -> ref(value.data.artifact());
            case ObjectStore.Artifact value -> ref(value);
            default -> null;
        });
    }

    @Override public void advance(Ticket t,Object result,BiConsumer<String,Integer> ready) {
        switch (t.stage()) {
            case "READ" -> {
                read=(Read)result;
                ready.accept("PLAN",-1);
            }
            case "PLAN" -> {
                prepared=(Prepared)result;
                if (read.old.stream().anyMatch(s -> s.winner()!=null)) ready.accept("RESTORE_PARTS",-1);
                else { ledger=new Sharding.Ledger(prepared.shards); fill(ready); }
            }
            case "RESTORE_PARTS" -> { ledger=(Sharding.Ledger)result; fill(ready); }
            case "ALIGN" -> {
                pending.addLast((Computed)result);
                flushWhenFree(ready);
            }
            case "FLUSH" -> {
                for (Computed c:writing) {
                    ledger.accept(c.source.slot(),c.part);
                    outstanding--;
                }
                writing=List.of();
                flushWhenFree(ready);
                fill(ready);
            }
            case "MERGE" -> {
                merged=(AlignmentSnapshot)result;
                read=null; ledger=null; prepared=null;
                ready.accept("SNAPSHOT",-1);
            }
            case "SNAPSHOT" -> {
                var value=(Saved)result;
                snapshotId=value.snapshot; reportId=value.report;
                verified=value.data.value(); merged=null;
                ready.accept("SCORE",-1);
            }
            case "RESTORE" -> {
                verified=(SnapshotStore.Verified)result;
                ready.accept("SCORE",-1);
            }
            case "SCORE" -> {
                score=(Report)result;
                ready.accept("REPORT",-1);
            }
            default -> throw new IllegalStateException("stage advance");
        }
    }

    private void flushWhenFree(BiConsumer<String,Integer> ready) {
        if (pending.isEmpty() || !writing.isEmpty()) return;
        writing=List.copyOf(pending);
        pending.clear();
        ready.accept("FLUSH",-1);
    }

    /** A window includes queued, running and computed-but-unpublished slots. */
    private void fill(BiConsumer<String,Integer> ready) {
        while (outstanding<WINDOW && cursor<prepared.shards.size()) {
            int slot=cursor++;
            if (prepared.plan.slots().get(slot).winner()!=null) continue;
            outstanding++;
            ready.accept("ALIGN",slot);
        }
        if (outstanding==0 && ledger.complete()) ready.accept("MERGE",-1);
    }
}
