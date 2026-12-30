import java.io.*;
import java.nio.file.*;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static java.nio.file.LinkOption.NOFOLLOW_LINKS;

/** Java 21. Black-box CLI regression only. Use a reviewed local JAR, an unpacked kit and a fresh work path. */
public class P2Gate {
    static final String STATUS = "batch_id,experiment_id,status,code,planned,merged";
    static final String ATTEMPT = "batch_id,experiment_id,stage,task_id,attempt,pool,worker,eligible_ns,submitted_ns,started_ns,finished_ns,outcome";
    static final String P1 = "5c8b17c1c52fde069a6d6b27ce7704bf3a31f31b14e6705782e1df85e2eb5ac6";
    static final String PLAN = "batch_id,experiment_id,ref,sim,tolerance";
    static final String FILES = "batch_id,experiment_id,file,sha256";
    static final Set<String> IO = Set.of("READ","SNAPSHOT","REPORT");
    static final Set<String> CPU = Set.of("PLAN","ALIGN","MERGE","SCORE");
    static void require(boolean valid, Object why) {
        if (!valid) throw new AssertionError(why);
    }
    static String hash(Path path) throws Exception {
        require(Files.isRegularFile(path, NOFOLLOW_LINKS), "Expected regular file: " + path);
        var d = MessageDigest.getInstance("SHA-256");
        try (var s=Files.newInputStream(path)) {
            var b=new byte[16384];
            for (int n; (n=s.read(b))!=-1;) d.update(b,0,n);
        }
        return HexFormat.of().formatHex(d.digest());
    }
    static Map<String,String> tree(Path root) throws Exception {
        require(Files.isDirectory(root,NOFOLLOW_LINKS),"Missing directory " + root);
        var result = new TreeMap<String,String>();
        try (var walk=Files.walk(root)) {
            for (Path p: walk.toList()) {
                require(!Files.isSymbolicLink(p),"Link in test output: " + p);
                if (!Files.isDirectory(p,NOFOLLOW_LINKS))
                    result.put(root.relativize(p).toString().replace(File.separatorChar,'/'),hash(p));
            }
        }
        return result;
    }
    static List<String[]> rows(Path p,String header) throws IOException {
        require(Files.isRegularFile(p,NOFOLLOW_LINKS),"Missing table " + p);
        var lines=Files.readAllLines(p);
        require(!lines.isEmpty() && header.equals(lines.getFirst()),"Wrong header " + p);
        var result=new ArrayList<String[]>();
        int columns=header.split(",").length;
        for(int i=1;i<lines.size();i++) {
            String[] cells=lines.get(i).split(",",-1);
            require(cells.length==columns,"Wrong width " + p + " line " + (i+1));
            result.add(cells);
        }
        return result;
    }
    static String id(String[] r) { return r[0]+"/"+r[1]; }
    static Map<String,String> statuses(Path path) throws IOException {
        var result=new TreeMap<String,String>();
        for(var r:rows(path,STATUS)) require(result.putIfAbsent(id(r),String.join(",",r))==null,"Duplicate "+id(r));
        return result;
    }
    static void equal(Map<String,String> want,Map<String,String> got,String label) {
        var keys=new TreeSet<>(want.keySet());keys.addAll(got.keySet());
        for (String key:keys) require(Objects.equals(want.get(key),got.get(key)),
            label+" "+key+" expected="+want.get(key)+" actual="+got.get(key));
    }
    static void files(Path kit,Path results,Set<String> selected,int count) throws Exception {
        var expected=new TreeMap<String,String>();
        for(var r:rows(kit.resolve("checks/expected-files.csv"),FILES)) {
            if(selected.contains(id(r)))
                require(expected.putIfAbsent(id(r)+"/"+r[2],r[3])==null,"Duplicate expected file");
        }
        require(expected.size()==count,"Unexpected oracle size");
        equal(expected,tree(results),"Business output");
    }
    static int trace(Path path,Map<String,String> want) throws IOException {
        var attempts=new HashSet<String>(); var accepted=new HashSet<String>(); var rejected=new HashSet<String>();
        var ok=new HashMap<String,Integer>(); var failed=new HashMap<String,Integer>();
        for (String[] r:rows(path,ATTEMPT)) {
            String id=id(r), stage=r[2], key=id+"/"+stage+"/"+r[3], outcome=r[11];
            require(want.containsKey(id) && (IO.contains(stage)||CPU.contains(stage)),"Unknown job or stage "+key);
            require(!r[3].isBlank() && Integer.parseInt(r[4])>0 && attempts.add(key+"/"+Integer.parseInt(r[4])),"Attempt "+key);
            boolean io=IO.contains(stage);
            require(r[5].equals(io?"io":"compute"),"Wrong pool "+key);
            long ready=Long.parseLong(r[7]), submit=Long.parseLong(r[8]);
            require(ready>=0 && submit>=ready,"Attempt clock "+key);
            if(outcome.equals("REJECTED")) {
                require(r[6].isEmpty() && r[9].isEmpty() && r[10].isEmpty(),"Rejected task actually ran "+key);
                rejected.add(key); continue;
            }
            require(accepted.add(key),"Duplicate start "+key);
            require(r[6].startsWith(io?"sc-io-":"sc-cpu-"),"Wrong worker "+key);
            long start=Long.parseLong(r[9]), finish=Long.parseLong(r[10]);
            require(submit<=start && start<=finish,"Non-monotonic "+key);
            require(outcome.equals("OK") || outcome.equals("FAILED"),"Unexpected terminal outcome "+key);
            if(outcome.equals("OK")) ok.merge(id+"/"+stage,1,Integer::sum);
            else {
                failed.merge(id,1,Integer::sum);
                var code=want.get(id).split(",")[3];
                require((code.equals("ALIGN_ERROR") && Set.of("READ","PLAN").contains(stage)) ||
                    (code.equals("SCORE_ERROR") && stage.equals("SCORE")), "Wrong failing stage "+key);
            }
        }
        require(accepted.containsAll(rejected),"Rejected fixture task never recovered");
        int shards=0;
        for(var item:want.entrySet()) {
            String id=item.getKey(); String[] r=item.getValue().split(",");
            int n=Integer.parseInt(r[4]);shards+=n;
            require(ok.getOrDefault(id+"/ALIGN",0)==n,"ALIGN count "+id);
            require(failed.getOrDefault(id,0)==(r[2].equals("FAILED")?1:0),"Failure count "+id);
            if(n>0) {
                for(String phase:List.of("READ","PLAN","MERGE","SNAPSHOT"))
                    require(ok.getOrDefault(id+"/"+phase,0)==1,"Stage "+id+"/"+phase);
            }
            for(String phase:List.of("SCORE","REPORT"))
                require(ok.getOrDefault(id+"/"+phase,0)==(r[3].equals("OK")?1:0),"Stage "+id+"/"+phase);
        }
        return shards;
    }
    static void run(Path dir,Path jar,String name,int expected,List<String> args) throws Exception {
        var exe=Path.of(System.getProperty("java.home"),"bin", File.separatorChar=='\\'?"java.exe":"java");
        var cmd=new ArrayList<>(List.of(exe.toString(),"-XX:-UsePerfData","-Dfile.encoding=UTF-8",
                "-Djava.io.tmpdir="+dir,"-jar",jar.toString()));
        cmd.addAll(args);
        var log=dir.resolve(name+".log");
        var pb=new ProcessBuilder(cmd).directory(dir.toFile()).redirectErrorStream(true).redirectOutput(log.toFile());
        for (var k:List.of("JAVA_TOOL_OPTIONS","_JAVA_OPTIONS","JDK_JAVA_OPTIONS","CLASSPATH")) pb.environment().remove(k);
        var p=pb.start();p.getOutputStream().close();
        if(!p.waitFor(180,TimeUnit.SECONDS)) {
            p.destroyForcibly().waitFor(10,TimeUnit.SECONDS);throw new AssertionError("Timeout "+log);
        }
        require(p.exitValue()==expected,name+" exit "+p.exitValue()+" expected "+expected+" see "+log);
    }
    static void oracle(Path kit,Path jar,Path dir) throws Exception {
        require(hash(jar).equals(P1),"Not the frozen P1 executable");
        var cases=kit.resolve("cases");
        var want=statuses(kit.resolve("checks/expected-status.csv"));
        var results=Files.createDirectory(dir.resolve("oracle"));
        var seen=new HashSet<String>(); int calls=0;
        for(String[] r:rows(cases.resolve("mixed.csv"),PLAN)) {
            String k=id(r);require(seen.add(k)&&want.containsKey(k),"Plan ID "+k);
            String code=want.get(k).split(",")[3];
            var out=results.resolve(k);var snap=out.resolve("snap");
            run(dir,jar,"align-"+(++calls),code.equals("ALIGN_ERROR")?2:0,List.of("align","--ref",cases.resolve(r[2]).toString(),
                    "--sim",cases.resolve(r[3]).toString(),"--out",snap.toString()));
            if(code.equals("ALIGN_ERROR"))continue;
            run(dir,jar,"score-"+(++calls),code.equals("SCORE_ERROR")?2:0,List.of("score","--snapshot",snap.toString(),
                "--tolerance",r[4],"--out",out.resolve("report").toString()));
        }
        require(calls==31 && seen.size()==18 && seen.equals(want.keySet()),"Incomplete P1 cases");
        files(kit,results,seen,74);

    }
    static void service(Path kit,Path jar,Path dir,String name,int n,int count,int exit) throws Exception {
        var plan=kit.resolve("cases/"+name+".csv");
        var target=dir.resolve(name+" result");
        var want=statuses(kit.resolve("checks/expected-status.csv"));
        var selected=new HashSet<String>();
        for(var r:rows(plan,PLAN))require(selected.add(id(r))&&want.containsKey(id(r)),"Plan "+id(r));
        require(selected.size()==n,"Plan size");want.keySet().retainAll(selected);
        var args=List.of("--plan="+plan,"--out="+target,"--shard-keys=3");
        run(dir,jar,name,exit,args);
        equal(want,statuses(target.resolve("status.csv")),"Status");
        files(kit,target.resolve("results"),selected,count);
        int aligned=trace(target.resolve("attempts.csv"),want);
        var before=tree(target);
        run(dir,jar,name+"-conflict",3,args);
        equal(before,tree(target),"Output changed on conflict");
        System.out.println(name+" jobs="+n+" files="+count+" alignedShards="+aligned+" exit="+exit+" conflict=3");
    }
    public static void main(String[] args) throws Exception {
        require(args.length==4 && Set.of("--oracle","--service").contains(args[0]),
            "java P2Gate.java --oracle|--service <kit-dir> <corresponding-jar> <new-directory>");
        Path kit=Path.of(args[1]).toRealPath(), jar=Path.of(args[2]).toRealPath();
        Path dst=Path.of(args[3]).toAbsolutePath().normalize();
        require(!dst.getParent().toRealPath().startsWith(kit),"Keep work outside the kit");
        var before=tree(kit);String base=hash(jar);
        Path dir=Files.createDirectory(dst).toRealPath();
        boolean checkP1=args[0].equals("--oracle");
        if(checkP1) oracle(kit,jar,dir);
        else {
            require(!P1.equals(base),"P2 service JAR required");
            service(kit,jar,dir,"positive",4,24,0);
            service(kit,jar,dir,"mixed",18,74,2);
        }
        equal(before,tree(kit),"Kit changed");
        require(base.equals(hash(jar)),"JAR changed");
        if(checkP1)System.out.println("P1_ORACLE_PASS jobs=18 calls=31 files=74 (serial only)");
        else System.out.println("P2_GATE_PASS business files and attempt records only");
    }
}
