import java.nio.file.*;
import java.util.*;
import java.util.function.Predicate;

/** Replay saved evidence using only JDK 21. Does not load a service class or start a pool. */
public class VerifyLedgers {
    static void ensure(boolean ok,String why) { if(!ok) throw new AssertionError(why); }

    static List<String[]> read(Path dir,String file) throws Exception {
        return Files.readAllLines(dir.resolve(file+".csv")).stream().skip(1).map(s->s.split(",",-1)).toList();
    }

    static long n(List<String[]> rows,Predicate<String[]> check) { return rows.stream().filter(check).count(); }

    static String attempt(String[] row,int start) {
        return String.join("/",Arrays.copyOfRange(row,start,start+5));
    }

    static void compare(Path root, Path d) throws Exception {
        String folder=root.relativize(d).toString().replace('\\','/');
        var a=read(d,"attempts");
        var events=read(d,"events");
        var timings=read(d,"timings");
        var counters=read(d,"counters");
        var statuses=read(d,"status");
        var snapshots=read(d,"pools");
        ensure(counters.size()==2 && !statuses.isEmpty(),folder);
        var attempts=new HashMap<String,String[]>();
        var once=new HashSet<String>();
        var byTask=new HashMap<String,Integer>();
        var eligible=new HashMap<String,String>();
        var correctStages=Map.of("READ","io","PLAN","compute","ALIGN","compute","MERGE","compute",
                "SNAPSHOT","io","SCORE","compute","REPORT","io");
        for(var row:a) {
            String id=attempt(row,0);
            String task=String.join("/",Arrays.copyOf(row,4));
            ensure(row.length==12 && row[5].equals(correctStages.get(row[2])),id);
            ensure(attempts.put(id,row)==null && byTask.merge(task,1,Integer::sum)==Integer.parseInt(row[4]),id);
            ensure(row[7].equals(eligible.computeIfAbsent(task,k->row[7])),id);
            ensure(Long.parseLong(row[7])<=Long.parseLong(row[8]),id);
            if (!row[11].equals("REJECTED")) ensure(once.add(task),id);
            if(row[9].isEmpty()) {
                ensure(row[6].isEmpty() && row[10].isEmpty()
                        && Set.of("REJECTED","CANCELLED").contains(row[11]),id);
            } else {
                ensure(row[6].startsWith(row[5].equals("io")?"sc-io-":"sc-cpu-"),id);
                ensure(!row[11].equals("REJECTED"),id);
            }
        }
        var timed=new HashSet<String>();
        for(var row:timings) {
            String key=attempt(row,0);
            var call=attempts.get(key);
            ensure(call!=null && timed.add(key) && row[5].equals(call[5]),key);
            for(int i=6;i<=8;i++) {
                long duration=Long.parseLong(row[i]);
                ensure(duration>=0 && duration==Long.parseLong(call[i+2])-Long.parseLong(call[i+1]),key);
            }
        }
        ensure(timed.size()==n(a,r->!r[9].isEmpty()),folder);
        var state=new HashMap<String,String>();
        var deferred=new HashSet<String>();
        var credit=new HashMap<String,Integer>();
        var index=new HashMap<String,Integer>();
        long seq=0;
        for(var e:events) {
            String key=attempt(e,2), pool=e[7],group=pool+"/"+e[2],action=e[8];
            ensure(Long.parseLong(e[0])==++seq,key);
            int delta=0;
            switch(action) {
                case "RETRY" -> { ensure(Integer.parseInt(e[6])>1 && !deferred.contains(key),key); delta=1; }
                case "REPLAY_RESUMED" -> { ensure(deferred.remove(key),key); delta=1; }
                case "CANCEL_REPLAY" -> ensure(deferred.remove(key),key);
                case "REPLAY_DEFERRED" -> {
                    ensure(Integer.parseInt(e[6])>1 && !state.containsKey(key) && deferred.add(key),key);
                    delta=-1;
                }
                case "RESERVED" -> {
                    ensure(attempts.containsKey(key) && state.put(key,"pending")==null,key);
                    if(e[6].equals("1")) delta=1;
                }
                case "ACCEPTED" -> {
                    ensure("pending".equals(state.put(key,"accepted")),key);
                    index.merge(pool,1,Integer::sum);
                }
                case "START" -> ensure("accepted".equals(state.put(key,"running")),key);
                case "REJECTED","CANCEL_UNSTARTED","OK","FAILED","CANCELLED" -> {
                    String before=switch(action) {
                        case "REJECTED" -> "pending";
                        case "CANCEL_UNSTARTED" -> "accepted";
                        default -> "running";
                    };
                    ensure(before.equals(state.remove(key)),key);
                    String expected=action.equals("CANCEL_UNSTARTED")?"CANCELLED":action;
                    ensure(expected.equals(attempts.remove(key)[11]),key);
                    delta=-1;
                }
            }
            ensure(index.getOrDefault(pool,0)==Integer.parseInt(e[13]),key);
            int global=credit.merge(pool,delta,Integer::sum),local=credit.merge(group,delta,Integer::sum);
            ensure(global>=local && local>=0 && Integer.parseInt(e[9])==global && Integer.parseInt(e[10])==local,key);
        }
        ensure(deferred.isEmpty() && attempts.isEmpty() && state.isEmpty() && credit.values().stream().allMatch(x->x==0),folder);
        var unique=new HashSet<String>();
        for(var s:statuses) {
            ensure(unique.add(s[0]+"/"+s[1]),folder);
            if(s[2].equals("SUCCEEDED")) {
                ensure(s[4].equals(s[5]) && Integer.parseInt(s[4])>0,folder);
                ensure(n(a,r->r[0].equals(s[0]) && r[1].equals(s[1]) && r[2].equals("ALIGN") && r[11].equals("OK"))
                        ==Integer.parseInt(s[4]),folder);
            }
        }
        for(var r:counters) {
            String pool=r[0];
            var calls=a.stream().filter(row->row[5].equals(pool)).toList();
            long submit=calls.size(),reject=n(calls,row->row[11].equals("REJECTED"));
            long accepted=submit-reject,retry=n(calls,row->Integer.parseInt(row[4])>1);
            long start=n(calls,row->!row[9].isEmpty());
            long ok=n(calls,row->row[11].equals("OK")),fail=n(calls,row->row[11].equals("FAILED"));
            long cancel=n(calls,row->row[11].equals("CANCELLED")&&!row[9].isEmpty());
            long never=n(calls,row->row[11].equals("CANCELLED")&&row[9].isEmpty());
            long late=n(events,row->row[7].equals(pool)&&row[8].equals("IGNORED_LATE"));
            long[] expected={submit,accepted,reject,retry,start,ok,fail,cancel,never,late,submit};
            for(int i=0;i<expected.length;i++) ensure(expected[i]==Long.parseLong(r[i+1]),folder+"/"+pool+"/"+i);
            ensure(accepted==start+never && start==ok+fail+cancel && r[13].equals("0")
                    && Long.parseLong(r[14])==reject,folder);
            ensure(n(snapshots,p->p[1].equals("CLOSED") && p[2].equals(pool)
                    && p[11].equals("true") && p[12].equals("true"))==1,folder);
            System.out.println(folder+","+String.join(",",r)+",PASS");
        }
    }

    public static void main(String[] args) throws Exception {
        Path root=Path.of(args[0]).toRealPath();
        try(var stream=Files.walk(root)) {
            var dirs=stream.filter(p->p.endsWith("counters.csv")).map(Path::getParent).sorted().toList();
            ensure(!dirs.isEmpty(),"No evidence");
            System.out.println("folder,"+Files.readAllLines(dirs.getFirst().resolve("counters.csv")).getFirst()+",result");
            for(var dir:dirs) compare(root,dir);
        }
    }
}
