package dev.simcompare.service;

import dev.simcompare.persistence.Work.Lease;
import dev.simcompare.persistence.Work.Ticket;

import java.io.*;
import java.nio.file.*;
import java.time.Instant;
import java.util.Locale;

/** Process-private, crash-readable journal. Times in nanos are comparable only within this owner. */
final class EventJournal implements AutoCloseable {
    private static final int ROWS=16000, SEGMENTS=16;
    private static final String FIELDS="utc\tmono_ns\tpid\towner\tthread\tevent\tpool\tbatch\tjob\tepoch\tstage\tslot\tattempt\tticket\tdetail";
    private final String owner;
    private final long pid=ProcessHandle.current().pid();
    private final Path location;
    private final long origin=System.nanoTime();
    private int segment, rows;
    private BufferedWriter sink;

    EventJournal(Path location,String owner) throws IOException {
        this.owner=owner;
        this.location=Files.createDirectory(location);
        roll();
        system("OPEN","segments="+SEGMENTS+" rows="+ROWS);
    }
    private Path path(int n) { return location.resolve(String.format(Locale.ROOT,"events-%06d.tsv",n)); }
    private void roll() throws IOException {
        if (sink!=null) sink.close();
        sink=Files.newBufferedWriter(path(++segment),StandardOpenOption.CREATE_NEW,StandardOpenOption.WRITE);
        if (segment>SEGMENTS) Files.delete(path(segment-SEGMENTS));
        rows=0;
        sink.write(FIELDS);
        sink.newLine();
    }

    void system(String event,String detail) { write(event,null,null,"",-1,"",detail); }
    void job(String event,Lease lease,String detail) { write(event,lease,null,"",-1,"",detail); }
    void ticket(String event,Ticket ticket,String detail) {
        write(event,ticket.lease(),ticket,ticket.stage(),ticket.slot(),Pipeline.pool(ticket.stage()),detail);
    }
    synchronized void write(String event,Lease l,Ticket t,String stage,int slot,String pool,String detail) {
        try {
            if (rows==ROWS) roll();
            long elapsed=System.nanoTime()-origin;
            String safe=detail.replace('\r',' ').replace('\n',' ').replace('\t',' ');
            sink.write(String.join("\t",Instant.now().toString(),Long.toString(elapsed),Long.toString(pid),
                    owner,Thread.currentThread().getName(),event,pool,l==null?"":l.batch(),l==null?"":l.id(),
                    l==null?"":Long.toString(l.epoch()),stage,Integer.toString(slot),t==null?"":""+t.attempt(),
                    t==null?"":t.id(),safe.substring(0,Math.min(safe.length(),384))));
            sink.newLine(); sink.flush();
            rows++;
        } catch (IOException failure) {
            // Observability failure must not change ownership or strand a real execution.
            System.getLogger(getClass().getName()).log(System.Logger.Level.ERROR,"Journal failure {0}",event);
        }
    }
    @Override public synchronized void close() {
        try { sink.close(); }
        catch (IOException e) { throw new UncheckedIOException(e); }
    }
}
