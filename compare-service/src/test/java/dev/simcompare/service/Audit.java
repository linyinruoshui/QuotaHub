package dev.simcompare.service;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

import static dev.simcompare.service.Scenario.rows;
import static org.junit.jupiter.api.Assertions.*;

/** Independent reconciliation of persisted records, without consulting the live coordinator. */
final class Audit {
    private Audit() {}

    static void verify(Path directory, Limits limits, int jobs) throws IOException {
        var stages=rows(directory.resolve("attempts.csv"));
        var events=rows(directory.resolve("events.csv"));
        var registrations=rows(directory.resolve("counters.csv"));
        var times=rows(directory.resolve("timings.csv"));
        assertEquals(2,registrations.size());
        Set<String> terminals = new HashSet<>();
        Set<String> accepted = new HashSet<>();
        Map<String,Integer> next = new HashMap<>();
        Map<String,String> firstEligible = new HashMap<>();
        Map<String,String[]> executed=new HashMap<>();
        Map<String,String[]> allAttempts=new HashMap<>();
        long realStarts=0;
        for (var r : stages) {
            assertEquals(12,r.length);
            String id=String.join("/",Arrays.copyOf(r,5));
            assertNull(allAttempts.put(id,r));
            String key=String.join("/",Arrays.copyOf(r,4));
            assertEquals(next.merge(key,1,Integer::sum).intValue(),Integer.parseInt(r[4]),key);
            assertEquals(r[7],firstEligible.computeIfAbsent(key,k -> r[7]));
            assertTrue(Long.parseLong(r[7])<=Long.parseLong(r[8]));
            if (r[11].equals("REJECTED") || r[9].isEmpty()) {
                assertTrue(r[6].isEmpty() && r[9].isEmpty() && r[10].isEmpty());
                assertTrue(Set.of("REJECTED","CANCELLED").contains(r[11]));
            } else {
                realStarts++;
                executed.put(id,r);
                assertTrue(Long.parseLong(r[8])<=Long.parseLong(r[9]) && Long.parseLong(r[9])<=Long.parseLong(r[10]));
                assertTrue(r[6].startsWith(r[5].equals("io")?"sc-io-":"sc-cpu-"));
            }
            if (!r[11].equals("REJECTED")) assertTrue(accepted.add(key),"duplicate effective execution "+key);
        }
        assertEquals(realStarts,times.size());
        for (var row : times) {
            String id=String.join("/",Arrays.copyOf(row,5));
            var match=executed.remove(id);
            assertNotNull(match,id);
            for (int i=6;i<9;i++) {
                long nanos=Long.parseLong(row[i]);
                assertTrue(nanos>=0);
                assertEquals(Long.parseLong(match[i+2])-Long.parseLong(match[i+1]),nanos,id);
            }
        }
        assertTrue(executed.isEmpty());
        for (var r : rows(directory.resolve("status.csv"))) {
            assertTrue(terminals.add(r[0]+"/"+r[1]));
            if (r[2].equals("SUCCEEDED")) {
                assertEquals(r[4],r[5]);
                assertTrue(Integer.parseInt(r[4])>0);
                assertEquals(Integer.parseInt(r[4]),stages.stream().filter(v->v[0].equals(r[0]) && v[1].equals(r[1])
                        && v[2].equals("ALIGN") && v[11].equals("OK")).count());
            }
        }
        assertEquals(jobs,terminals.size());
        long sequence=0;
        Map<String,Long> index=new HashMap<>();
        Map<String,Integer> held=new HashMap<>();
        Map<String,String> states=new HashMap<>();
        long lastTime=0;
        for (var e : events) {
            assertEquals(++sequence,Long.parseLong(e[0]));
            int all=Integer.parseInt(e[9]), batch=Integer.parseInt(e[10]);
            boolean io=e[7].equals("io");
            long eventTime=Long.parseLong(e[1]);
            assertTrue(eventTime>=lastTime);
            lastTime=eventTime;
            String id=String.join("/",Arrays.copyOfRange(e,2,7));
            String name=e[8], lane=e[7], group=lane+"/"+e[2];
            boolean reserved=name.equals("RESERVED");
            boolean transfer=(reserved && e[6].equals("1"))||name.equals("RETRY")||name.equals("REPLAY_RESUMED");
            if (name.equals("REPLAY_DEFERRED")) {
                assertFalse(states.containsKey(id));
                assertTrue(Integer.parseInt(e[6])>1);
                held.merge(lane,-1,Integer::sum);
                held.merge(group,-1,Integer::sum);
            }
            boolean end=Set.of("OK","FAILED","CANCELLED","REJECTED","CANCEL_UNSTARTED").contains(name);
            if (transfer) {
                held.merge(lane,1,Integer::sum);
                held.merge(group,1,Integer::sum);
            }
            if (reserved) {
                assertTrue(allAttempts.containsKey(id),id);
                assertNull(states.put(id,name));
            }
            if (name.equals("ACCEPTED")) assertEquals("RESERVED",states.put(id,name),id);
            if (name.equals("START")) assertEquals("ACCEPTED",states.put(id,name),id);
            if (end) {
                String previous=switch (name) {
                    case "REJECTED" -> "RESERVED";
                    case "CANCEL_UNSTARTED" -> "ACCEPTED";
                    default -> "START";
                };
                assertEquals(previous,states.remove(id),id);
                var attempt=allAttempts.remove(id);
                assertNotNull(attempt,id);
                assertEquals(name.equals("CANCEL_UNSTARTED")?"CANCELLED":name,attempt[11]);
                held.merge(lane,-1,Integer::sum);
                held.merge(group,-1,Integer::sum);
            }
            assertEquals(held.getOrDefault(lane,0).intValue(),all,id);
            assertEquals(held.getOrDefault(group,0).intValue(),batch,id);
            assertTrue(batch>=0 && batch<=all);
            assertTrue(all<=(io?limits.ioGlobal():limits.computeGlobal()));
            assertTrue(batch<=(io?limits.ioPerBatch():limits.computePerBatch()));
            if (!e[11].isBlank()) {
                String[] ring=e[11].split("\\|");
                assertEquals(ring.length,new HashSet<>(List.of(ring)).size(),"batch duplicated in ring");
            }
            if (e[8].equals("ACCEPTED")) {
                assertEquals(index.merge(e[7],1L,Long::sum).longValue(),Long.parseLong(e[13]));
            }
        }
        assertTrue(states.isEmpty());
        assertTrue(allAttempts.isEmpty());
        assertTrue(held.values().stream().allMatch(n->n==0));
        for (var lane : registrations) {
            var calls=stages.stream().filter(r->r[5].equals(lane[0])).toList();
            var history=events.stream().filter(e->e[7].equals(lane[0])).toList();
            long submit=calls.size(), reject=calls.stream().filter(r->r[11].equals("REJECTED")).count();
            long start=calls.stream().filter(r->!r[9].isEmpty()).count();
            long retry=calls.stream().filter(r->Integer.parseInt(r[4])>1).count();
            long ok=calls.stream().filter(r->r[11].equals("OK")).count();
            long fail=calls.stream().filter(r->r[11].equals("FAILED")).count();
            long cancelled=calls.stream().filter(r->r[11].equals("CANCELLED")&&!r[9].isEmpty()).count();
            long never=calls.stream().filter(r->r[11].equals("CANCELLED")&&r[9].isEmpty()).count();
            long late=history.stream().filter(r->r[8].equals("IGNORED_LATE")).count();
            long[] checks={submit,submit-reject,reject,retry,start,ok,fail,cancelled,never,late,submit};
            for(int i=0;i<checks.length;i++) assertEquals(checks[i],Long.parseLong(lane[i+1]),lane[0]+" field "+(i+1));
            assertEquals(submit,history.stream().filter(r->r[8].equals("RESERVED")).count());
            assertEquals(submit-reject,history.stream().filter(r->r[8].equals("ACCEPTED")).count());
            assertEquals(reject,history.stream().filter(r->r[8].equals("REJECTED")).count());
            assertEquals(start,history.stream().filter(r->r[8].equals("START")).count());
            long withdrawn=history.stream().filter(r->r[8].equals("CANCEL_REPLAY")).count();
            assertEquals(retry+withdrawn,history.stream().filter(r->r[8].equals("RETRY")).count());
            assertEquals(submit-reject,start+never);
            assertEquals(start,ok+fail+cancelled);
            assertEquals(0,Long.parseLong(lane[13]));
            assertEquals(reject,Long.parseLong(lane[14]));
        }
        for (var r:rows(directory.resolve("batch-peaks.csv"))) {
            assertTrue(Integer.parseInt(r[2])<=Integer.parseInt(r[3]));
            assertEquals("0",r[4]);
        }
        Files.writeString(directory.resolve("audit.txt"),"T10 PASS jobs="+jobs+" attempts="+stages.size()
                +" accepted="+accepted.size()+" started="+realStarts+" unexplained=0 duplicate_effects=0 negative_credits=0\n");
    }
}
