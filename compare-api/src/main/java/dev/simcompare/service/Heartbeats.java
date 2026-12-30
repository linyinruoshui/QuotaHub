package dev.simcompare.service;

import dev.simcompare.persistence.*;
import dev.simcompare.persistence.Work.Lease;
import dev.simcompare.persistence.Work.Policy;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

/** The set is bounded by the local job cap. A stuck or dead owner cannot be kept alive forever. */
final class Heartbeats implements AutoCloseable {
    private final LeaseQueue queue;
    private final Checkpoints hooks;
    private final EventJournal log;
    private final Thread owner;
    private final Consumer<Lease> lost;
    private final Thread worker;
    private final ConcurrentHashMap<String,Lease> watches=new ConcurrentHashMap<>();
    private final long period, stall;
    private volatile long pulse=System.nanoTime();
    private volatile boolean running=true;

    Heartbeats(LeaseQueue queue,Checkpoints hooks,EventJournal log,Thread owner,
               Policy policy,Consumer<Lease> lost) {
        this.queue=queue; this.hooks=hooks; this.log=log; this.owner=owner; this.lost=lost;
        period=TimeUnit.MILLISECONDS.toNanos(policy.heartbeatMillis());
        stall=TimeUnit.MILLISECONDS.toNanos(Math.max(30000L,policy.leaseMillis()*3L));
        worker=Thread.ofPlatform().name("sc-heartbeat").unstarted(this::run);
    }
    void start() { worker.start(); }
    void pulse() { pulse=System.nanoTime(); }
    void add(Lease l) { watches.put(l.id(),l); }
    void remove(Lease l) { watches.remove(l.id(),l); }

    private void run() {
        while (running && owner.isAlive()) {
            long next=System.nanoTime()+period;
            if (System.nanoTime()-pulse<stall && hooks.permitted("PULSE")) {
                for (var l:watches.values()) {
                    if (!running || !owner.isAlive() || System.nanoTime()-pulse>=stall) break;
                    try {
                        if (queue.renew(l)) log.job("RENEWED",l,"");
                        else if (watches.remove(l.id(),l)) {
                            log.job("STALE_RENEW",l,"matched=0");
                            lost.accept(l);
                        }
                    } catch (RuntimeException unavailable) {
                        log.job("PULSE_DB_ERROR",l,unavailable.getClass().getSimpleName());
                        break;
                    }
                }
            }
            LockSupport.parkNanos(Math.max(1,next-System.nanoTime()));
        }
    }

    @Override public void close() {
        running=false;
        LockSupport.unpark(worker);
        boolean interrupted=false;
        while (worker.isAlive()) {
            try { worker.join(); }
            catch (InterruptedException ex) { interrupted=true; }
        }
        watches.clear();
        if (interrupted) Thread.currentThread().interrupt();
    }
}
