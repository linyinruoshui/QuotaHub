package dev.simcompare.service;

import io.simcompare.pool.PoolView;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import static java.nio.file.StandardOpenOption.CREATE_NEW;

/** All files here are single-writer. Worker timestamps arrive as immutable mailbox events. */
final class Trace implements AutoCloseable {
    private final Path root;
    private final Observer observer;
    private final long origin=System.nanoTime();
    private final List<BufferedWriter> writers = new ArrayList<>();
    private final BufferedWriter events,attempts,status,timings,diagnostics,pools,counts,batches,replays;
    private long sequence;

    record Event(long seq, long time, Work work, String name, int global, int batch,
                 String ring, int position, long acceptedIndex) {}

    Trace(Path root, Observer observer) throws IOException {
        this.root=root;
        this.observer=observer;
        try {
            events=write("events.csv","seq,time_ns,batch_id,experiment_id,stage,task_id,attempt,pool,event,in_flight,batch_in_flight,ready_batches,position,accepted_index");
            attempts=write("attempts.csv","batch_id,experiment_id,stage,task_id,attempt,pool,worker,eligible_ns,submitted_ns,started_ns,finished_ns,outcome");
            timings=write("timings.csv","batch_id,experiment_id,stage,task_id,attempt,pool,dispatch_wait_ns,submit_to_start_ns,execution_ns");
            status=write("status.csv","batch_id,experiment_id,status,code,planned,merged");
            diagnostics=write("diagnostics.txt","batch/experiment code detail");
            pools=write("pools.csv","time_ns,phase,pool,core,max,size,active,queued,capacity,remaining,rejected,shutdown,terminated");
            counts=write("counters.csv","pool,submitted,accepted,rejected,retried,started,ok,failed,cancelled,never_started,late,releases,peak,remaining,executor_rejected");
            batches=write("batch-peaks.csv","pool,batch_id,peak,limit,remaining");
            replays=write("replays.csv","time_ns,batch_id,experiment_id,stage,task_id,attempt,pool,reason,refusal_sequence,refusal_generation,registered_generation,consumed_generation,timer_ns");
        } catch (IOException error) {
            try { close(); } catch (IOException suppressed) { error.addSuppressed(suppressed); }
            throw error;
        }
    }

    long now() { return System.nanoTime()-origin; }

    private BufferedWriter write(String name, String header) throws IOException {
        var writer=Files.newBufferedWriter(root.resolve(name),StandardCharsets.UTF_8,CREATE_NEW);
        writers.add(writer);
        writer.write(header+"\n");
        return writer;
    }

    private static void row(BufferedWriter writer, String text) {
        try { writer.write(text); writer.write('\n'); }
        catch (IOException error) { throw new UncheckedIOException(error); }
    }

    void event(String name, Work work, Lane lane) {
        var event = new Event(++sequence,now(),work,name,lane.inFlight,lane.held(work.batch()),lane.order(),
                lane.position(work.batch()),lane.accepted);
        row(events,event.seq+","+event.time+","+work.prefix()+","+event.name+","+event.global+","+event.batch+","
                +event.ring+","+event.position+","+event.acceptedIndex);
        observer.event(event);
    }

    void attempt(Work work, long eligible, long submitted, String worker, Long start, Long end, String outcome) {
        row(attempts,work.prefix()+","+worker+","+eligible+","+submitted+","+(start==null?"":start)+","
                +(end==null?"":end)+","+outcome);
        if (start!=null && end!=null) {
            if (eligible>submitted || submitted>start || start>end) throw new IllegalStateException("Non-monotone clock");
            row(timings,work.prefix()+","+(submitted-eligible)+","+(start-submitted)+","+(end-start));
        }
    }

    void replay(Task task, Work work, String reason) {
        row(replays,now()+","+work.prefix()+","+reason+","+task.refusalSequence+","+task.refusedAt+","
                +task.registeredAt+","+task.consumedAt+","+task.notBefore);
    }

    void terminal(Experiment job) {
        var key=job.spec.key();
        row(status,key.batch()+","+key.experiment()+","+(job.success?"SUCCEEDED,OK":"FAILED,"+job.failure)
                +","+job.planned+","+job.merged);
        if (!job.success) row(diagnostics,key+" "+job.failure+" "+job.diagnostic.replace('\n',' ').replace('\r',' '));
    }

    void snapshot(String phase, PoolView v) {
        row(pools,now()+","+phase+","+v.poolId()+","+v.core()+","+v.max()+","+v.poolSize()+","+v.active()+","
                +v.queued()+","+v.capacity()+","+v.remaining()+","+v.rejected()+","+v.shutdown()+","+v.terminated());
    }

    void counters(Lane lane) {
        row(counts,lane.name()+","+lane.submissions+","+lane.accepted+","+lane.rejected+","+lane.retried+","
                +lane.started+","+lane.succeeded+","+lane.failed+","+lane.cancelled+","+lane.neverStarted+","
                +lane.late+","+lane.releases+","+lane.peak+","+lane.inFlight+","+lane.executor.rejectionCount());
        lane.peaks.forEach((id,peak) -> row(batches,lane.name()+","+id+","+peak+","+lane.batchLimit+","+lane.held(id)));
    }

    void shutdown(String text) { row(diagnostics,"[LIFECYCLE] "+text); }

    @Override public void close() throws IOException {
        IOException issue = null;
        for (var writer : writers) {
            try { writer.close(); }
            catch (IOException e) {
                if (issue==null) issue=e;
                else issue.addSuppressed(e);
            }
        }
        if (issue!=null) throw issue;
    }
}
