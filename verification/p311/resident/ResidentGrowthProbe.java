package dev.simcompare.service;

import dev.simcompare.persistence.Attempts;
import dev.simcompare.persistence.Checkpoints;
import dev.simcompare.persistence.Database;
import dev.simcompare.persistence.TestCompletion;
import dev.simcompare.persistence.Work.Policy;
import dev.simcompare.persistence.Work.Ticket;
import io.simcompare.pool.ManagedExecutor;
import io.simcompare.pool.PoolChange;
import io.simcompare.pool.PoolRegistry;
import io.simcompare.pool.PoolSpec;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.function.BiConsumer;

import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Real Resident and ThreadPoolExecutor. The single-row SQL projection does not model InnoDB.
 * Only the toy workflow and time of the second worker's first dequeue are controlled.
 */
public final class ResidentGrowthProbe {
    enum Mode { SELECTED, AFTER_RESERVE, PRE_EXECUTE, MAX_ONLY, SATURATED, TIMER_AFTER_DEFER }

    private static final Policy POLICY = new Policy(15000, 4000, 30, 3, 3);
    private static final String THIRD = " FROM sc_attempt WHERE stage='ALIGN' AND slot_no=2";
    private static void check(boolean ok, String message) {
        if (!ok) throw new AssertionError(message);
    }
    private static void await(CountDownLatch gate, String label) {
        try {
            check(gate.await(8, SECONDS), "timeout at " + label);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    // No modification of offer, available space, saturation or the refusal handler.
    private static final class DelayedTake extends ArrayBlockingQueue<Runnable> {
        private static final long serialVersionUID = 1L;
        final CountDownLatch waiting = new CountDownLatch(1);
        final CountDownLatch resume = new CountDownLatch(1);

        DelayedTake(int capacity) { super(capacity); }
        private void beforeTake() throws InterruptedException {
            waiting.countDown();
            check(resume.await(8, SECONDS), "missing dequeue release");
        }
        @Override public Runnable take() throws InterruptedException {
            beforeTake();
            return super.take();
        }
        @Override public Runnable poll(long timeout, TimeUnit unit) throws InterruptedException {
            beforeTake();
            return super.poll(timeout, unit);
        }
    }

    private static PoolSpec spec(String id) {
        return new PoolSpec(id, 1, 1, Duration.ofSeconds(15), 1, "probe-" + id + "-", Duration.ofSeconds(3));
    }

    private static final class Scenario implements Checkpoints {
        final Mode mode;
        final DelayedTake queue = new DelayedTake(1);
        final ManagedExecutor compute = new ManagedExecutor(spec("compute"), n -> queue);
        final CountDownLatch first = new CountDownLatch(1), releaseFirst = new CountDownLatch(1);
        final CountDownLatch split = new CountDownLatch(1), proceed = new CountDownLatch(1);
        final CountDownLatch retired = new CountDownLatch(1);
        final AtomicIntegerArray starts = new AtomicIntegerArray(3);
        final PoolRegistry pools = new PoolRegistry();
        final Database db;
        final Path journal;
        volatile boolean grew;
        volatile String heldTicket;

        Scenario(Mode mode, Database db, Path journal) {
            this.mode = mode;
            this.db = db;
            this.journal = journal;
            pools.register("io", new ManagedExecutor(spec("io")));
            pools.register("compute", compute);
        }

        void increase(int core) {
            check(pools.change(new PoolChange("compute", core, 2)).status() == PoolChange.Status.APPLIED,
                    "resize " + core + "/2");
        }

        Pipeline.Factory factory() {
            var attempts = new Attempts(db, POLICY, this);
            var completion = new TestCompletion(db, POLICY);
            return lease -> new Pipeline() {
                final List<Ticket> results = new ArrayList<>();
                public String first() { return "READ"; }
                public Object execute(Ticket t) {
                    if (t.stage().equals("ALIGN")) {
                        starts.incrementAndGet(t.slot());
                        if (t.slot() == 0) {
                            first.countDown();
                            await(releaseFirst, "first worker");
                        }
                    }
                    return null;
                }
                public void commit(Ticket t, Object value) {
                    if (t.stage().equals("READ")) attempts.ok(t);
                    else if (t.stage().equals("REPORT")) completion.finish(results, t);
                    else throw new AssertionError("unexpected commit " + t.stage());
                }
                public boolean confirmed(Ticket t, Object x) { return false; }
                public void advance(Ticket t, Object x, BiConsumer<String, Integer> ready) {
                    if (t.stage().equals("READ")) {
                        for (int slot = 0; slot < 3; slot++) ready.accept("ALIGN", slot);
                    } else {
                        results.add(t);
                        if (results.size() == 3) ready.accept("REPORT", -1);
                    }
                }
            };
        }

        private void barrier(String id) {
            if (split.getCount() == 0) return;
            heldTicket = id;
            split.countDown();
            await(proceed, "resize from outside the coordinator");
        }
        @Override public void submitted(Ticket t) {
            if (mode == Mode.AFTER_RESERVE && t.slot() == 2 && t.attempt() == 2) barrier(t.id());
        }

        @Override public void hit(String point, String job, String id, int slot) {
            if (point.equals("BEFORE_RETIRE")) retired.countDown();
            if (point.equals("PRE_EXECUTE_ALIGN") && slot == 1) await(first, "first ALIGN");
            if (slot != 2) return;
            if (point.equals("REJECTED_ALIGN") && mode != Mode.SATURATED) {
                check(compute.rejectionCount() == 1 && queue.size() == 1, "wrong initial load");
                grew = true;
                increase(1);
            }
            if (!grew) return;
            if (mode == Mode.SELECTED && point.equals("GROWTH_SELECTED_ALIGN")) barrier(id);
            if ((mode == Mode.PRE_EXECUTE || mode == Mode.TIMER_AFTER_DEFER)
                    && point.equals("PRE_EXECUTE_ALIGN")) barrier(id);
        }

        int count(String clause) {
            return db.metadata.queryForObject("SELECT COUNT(*)" + THIRD + " AND " + clause, Integer.class);
        }

        String trace() throws Exception {
            return Files.readString(journal.resolve("events-000001.tsv"));
        }

        void interleave(boolean baseline) throws Exception {
            await(split, "growth candidate " + mode);
            int reserved = count("state='RESERVED'");
            check(reserved == (mode == Mode.SELECTED ? 0 : 1), "unexpected number of reserved tickets");
            if (reserved == 1) check(heldTicket.equals(db.metadata.queryForObject(
                    "SELECT ticket_id" + THIRD + " AND state='RESERVED'", String.class)), "wrong reservation");
            increase(2);
            await(queue.waiting, "new worker ready to dequeue");
            check(compute.generation() == 2 && compute.getPoolSize() == 2 && queue.size() == 1,
                    "missed the two-growth window");
            proceed.countDown();
            if (!baseline) {
                long cutoff = System.nanoTime() + SECONDS.toNanos(3);
                while (!trace().contains("\tGROWTH_DEFERRED\t")) {
                    check(System.nanoTime() < cutoff && compute.rejectionCount() == 1, "missing deferral");
                    Thread.sleep(2);
                }
                check(count("state='RESERVED'") == 1, "missing parked ticket");
                check(count("state='REJECTED'") == 1, "spurious rejection");
                if (mode != Mode.TIMER_AFTER_DEFER) queue.resume.countDown();
            }
        }

        void run(boolean baseline) throws Exception {
            boolean splitCase = mode != Mode.MAX_ONLY && mode != Mode.SATURATED;
            boolean overload = (baseline && splitCase) || mode == Mode.SATURATED || mode == Mode.TIMER_AFTER_DEFER;
            int delay = mode == Mode.SATURATED ? 150 : mode == Mode.TIMER_AFTER_DEFER ? 600 : 3000;
            var backoff = Duration.ofMillis(delay);
            var limits = new Limits(2, 2, 3, 3, 32, 1, 4096, 4096, 2, backoff, backoff, Duration.ofSeconds(4));
            if (!splitCase) queue.resume.countDown();
            try (pools; var owner = new Resident(pools, new GateAuth(), db, factory(), this, limits, POLICY, journal)) {
                try {
                    if (splitCase) interleave(baseline);
                    long cutoff = System.nanoTime() + SECONDS.toNanos(6);
                    while (starts.get(2) == 0 && !"FAILED".equals(db.metadata.queryForObject(
                            "SELECT state FROM sc_job", String.class))) {
                        check(System.nanoTime() < cutoff, "last submission timed out");
                        Thread.sleep(3);
                    }
                } finally {
                    proceed.countDown();
                    queue.resume.countDown();
                    releaseFirst.countDown();
                }
            }
            await(retired, "resident cleanup");
            String journalText = trace();
            String state = db.metadata.queryForObject("SELECT state FROM sc_job", String.class);
            String code = db.metadata.queryForObject("SELECT code FROM sc_job", String.class);
            long elapsedUs = db.metadata.queryForObject("SELECT end.ended_at - start.ended_at FROM sc_attempt start "
                    + "JOIN sc_attempt end ON start.slot_no=2 AND end.slot_no=2 AND start.attempt_no=1 AND end.attempt_no=2",
                    Long.class);
            var rows = db.metadata.run("SELECT * FROM sc_attempt ORDER BY reserved_at");
            Files.writeString(journal.resolve("attempts.json"), rows.toPrettyString());
            long calls = journalText.lines().filter(s -> s.contains("\tEXECUTE\t") && s.contains("\tALIGN\t2\t")).count();
            System.out.printf("%s state=%s code=%s refusals=%d generation=%d starts=%s retry_end_us=%d calls=%d%n",
                    mode, state, code, compute.rejectionCount(), compute.generation(), starts, elapsedUs, calls);
            check(state.equals(overload ? "FAILED" : "SUCCEEDED"), "unexpected state " + state);
            check(code.equals(overload ? "OVERLOADED" : "OK"), "unexpected terminal " + code);
            check(compute.rejectionCount() == (overload ? 2 : 1), "pool refusal count");
            check(count("state='REJECTED' AND kind='SATURATED'") == compute.rejectionCount(), "DB refusal count");
            check(count("1=1") == 2 && calls == 2, "physical calls must match ticket count");
            check(starts.get(0) == 1 && starts.get(2) == (overload ? 0 : 1), "wrong starts");
            if (!overload) check(starts.get(1) == 1, "slot 1 should run once");
            if (splitCase && !baseline) {
                check(journalText.contains("\tRESUME_RESERVED\t"), "ticket never resumed");
                if (mode != Mode.SELECTED) check(heldTicket.equals(db.metadata.queryForObject(
                        "SELECT ticket_id" + THIRD + " AND attempt_no=2", String.class)), "ticket identity");
            }
            check(db.metadata.queryForObject("SELECT COUNT(*) FROM sc_attempt WHERE ended_at IS NULL", Integer.class) == 0,
                    "dangling attempts");
            check(db.metadata.queryForObject("SELECT COUNT(*) FROM sc_event WHERE event_name='JOB_TERMINAL'", Integer.class) == 1,
                    "duplicate terminal");
            check(journalText.contains("\tCLEANUP\t") && !journalText.contains("LEDGER_ERROR"), "ledger not settled");
            boolean timer = mode == Mode.SATURATED || mode == Mode.TIMER_AFTER_DEFER;
            check(timer == (elapsedUs >= delay * 1000L), "early vs timer behavior");
        }
    }

    public static void main(String[] args) throws Exception {
        boolean baseline = Boolean.parseBoolean(args[3]);
        System.out.println("Resident, real worker threads, synthetic pipeline, serialized SQLite projection only");
        for (Mode mode : Mode.values()) {
            if (baseline && (mode == Mode.SELECTED || mode == Mode.TIMER_AFTER_DEFER)) continue;
            try (var db = new Database(args[0], args[1])) {
                new Scenario(mode, db, Path.of(args[2]).resolve(mode.name())).run(baseline);
            }
        }
    }
}
