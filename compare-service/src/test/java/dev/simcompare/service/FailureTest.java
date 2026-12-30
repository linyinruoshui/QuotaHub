package dev.simcompare.service;

import org.junit.jupiter.api.Test;
import java.io.IOException;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import static org.junit.jupiter.api.Assertions.*;

class FailureTest extends Scenario {
    @Test void oneShardFailsLateSiblingsCannotPublishHealthyExperimentSurvives() throws Exception {
        var entered=new CountDownLatch(1);
        var stopped=new CountDownLatch(1);
        var probe=new Probe();
        probe.worker=(w,pool)->{
            if (w.stage()==Stage.ALIGN && w.key().experiment().equals("fault")) {
                if (w.slot()==0) { entered.countDown(); await(stopped); }
                if (w.slot()==1) { await(entered); throw new IOException("injected shard failure"); }
            }
        };
        probe.control=e->{
            if (is(e,"CANCEL_PENDING",Stage.ALIGN) && e.work().key().experiment().equals("fault")) stopped.countDown();
        };
        try (var run=new Run("T08/isolation",pools(1,2,8),limits(2,2,4),3,probe)) {
            run.add(job("batch","fault","hot","0.09"),job("batch","healthy","basic","0.10"));
            assertEquals(1,run.finish(4).succeeded());
            var failure=probe.matching(e->e.work().key().experiment().equals("fault"));
            assertEquals(1,failure.stream().filter(e->is(e,"FAILED",Stage.ALIGN)).count());
            assertEquals(2,failure.stream().filter(e->is(e,"CANCEL_PENDING",Stage.ALIGN)).count());
            assertEquals(1,failure.stream().filter(e->is(e,"IGNORED_LATE",Stage.ALIGN)).count());
            assertTrue(failure.stream().noneMatch(e->e.work().stage().publishes()||e.name().equals("RETRY")));
            assertFalse(Files.exists(run.out.resolve("results/batch/fault")));
            assertTrue(Files.exists(run.out.resolve("results/batch/healthy/report/summary.csv")));
            assertTrue(Files.readString(run.out.resolve("diagnostics.txt")).contains("injected shard failure"));
            assertTrue(Files.readString(run.out.resolve("status.csv")).contains("batch,fault,FAILED,SYSTEM_ERROR,4,0"));
        }
    }

    static Limits budget(long pair,long total) {
        return new Limits(3,2,3,2,5,2,pair,total,4,Duration.ofMillis(3),Duration.ofMillis(8),FINISH);
    }

    @Test void oversizedHeadNeverReadsAndFollowingSmallPairCompletes() throws Exception {
        var big=job("batch","oversize","long100","0.1");
        var small=job("batch","small","short1","0.1");
        assertTrue(big.bytes()>small.bytes());
        for (int i=0;i<2;i++) {
            var bounds=i==0?budget(small.bytes(),big.bytes()):budget(big.bytes(),small.bytes());
            try (var run=new Run("T08/oversize-"+i,pools(1,2,8),bounds,3,new Probe())) {
                run.add(big,small);
                var result=run.finish(4);
                assertEquals(small.bytes(),result.peakBytes());
                assertEquals(1,result.succeeded());
                assertTrue(Files.readString(run.out.resolve("status.csv")).contains("oversize,FAILED,BUDGET_EXCEEDED,0,0"));
                assertFalse(Files.readString(run.out.resolve("attempts.csv")).contains(",oversize,"));
                assertTrue(Files.exists(run.out.resolve("results/batch/small/report/summary.csv")));
            }
        }
    }

    @Test void admissionRefundsAfterBadReadAndAfterSuccess() throws Exception {
        var a=job("a","bad","duplicate","0.10");
        var b=job("b","good","basic","0.10");
        var c=job("c","later","basic","0.10");
        long bytes=Math.max(a.bytes(),b.bytes());
        var probe=new Probe();
        try (var run=new Run("T08/admissions",pools(2,2,8),budget(bytes,bytes),3,probe)) {
            run.add(a,b,c);
            var summary=run.finish(2);
            assertEquals(1,summary.peakJobs());
            assertEquals(bytes,summary.peakBytes());
            assertEquals(2,summary.succeeded());
            var order=probe.matching(e->is(e,"READY",Stage.READ)||e.name().startsWith("JOB_"))
                    .stream().map(e->e.work().batch()+"/"+e.name()).toList();
            assertEquals(List.of("a/READY","a/JOB_ALIGN_ERROR","b/READY","b/JOB_OK","c/READY","c/JOB_OK"),order);
        }
    }

    @Test void pathRowIdAndOutputValidationPrecedesDispatch() throws Exception {
        var base=Files.createDirectories(RECORDS.resolve("T08/invalid/in"));
        var plan=base.resolve("plan.csv");
        Files.writeString(base.resolve("ref.csv"),"channel,frame,value\nA,1,0\n");
        Files.writeString(base.getParent().resolve("outside.csv"),"channel,frame,value\nA,1,0\n");
        String header="batch_id,experiment_id,ref,sim,tolerance\n",row="a,key,ref.csv,ref.csv,0.1\n";
        var bad=List.of(header,header+row+row,header+row+"a,KEY,ref.csv,ref.csv,0.1\n",
                header+row+"A,second,ref.csv,ref.csv,0.1\n",header+row.replace("key","A".repeat(65)),
                header+row.replace("key","Nul"),header+row.replace("key","lPt3"),header+row.replace("key","CON"),
                header+row.replace("key",".."),header+row.replace("key",""),header+row.replace("key","bad id"),
                header+row.replace("ref.csv","../outside.csv"),header+row.replace("ref.csv","..\\outside.csv"),
                header+row.replace("ref.csv","/outside.csv"),header+row.replace("ref.csv","Z:\\outside.csv"),
                header+row.replace("ref.csv","\\\\host\\share\\data.csv"),header+row.replace("ref.csv","missing.csv"),
                header+row.replace("ref.csv","\"ref.csv\""),header+row.replace("key","\"x\""),
                "\ufeff"+header+row,header+row+"\n",header+row.replace("key","as,df"),header+row+"a".repeat(4097));
        for (var content:bad) {
            Files.writeString(plan,content);
            assertThrows(IllegalArgumentException.class,()->BatchPlan.read(plan,3),content);
        }
        Files.write(plan,new byte[]{(byte)0xff,(byte)0xfe,0});
        assertThrows(IllegalArgumentException.class,()->BatchPlan.read(plan,3));
        Files.writeString(plan,header+row+row.replace("key","valid2"));
        assertThrows(IllegalArgumentException.class,()->BatchPlan.read(plan,1));
        assertEquals(2,BatchPlan.read(plan,2).size());
        Files.writeString(plan,header+row+row);
        Path out=base.getParent().resolve("new out");
        String[] args={"--plan="+plan,"--out="+out,"--shard-keys=3"};
        assertEquals(2,SimCompareApp.run(args));
        assertFalse(Files.exists(out));
        for(String k:List.of("0","-1","100001","abc","")) {
            assertEquals(2,SimCompareApp.run(new String[]{args[0],args[1],"--shard-keys="+k}));
        }
        assertFalse(Files.exists(out));
        Files.createDirectory(out);
        Path marker=Files.writeString(out.resolve("marker"),"unchanged");
        assertEquals(3,SimCompareApp.run(args));
        assertEquals("unchanged",Files.readString(marker));
        try (var children=Files.list(out)) { assertEquals(1,children.count()); }
        assertThrows(FileAlreadyExistsException.class,()->BatchPlan.createOutput(out));
        assertTrue(SimCompareApp.workerNames().isEmpty());
        Files.writeString(base.getParent().resolve("validation.txt"),"rejected plans="+bad.size()
                +" plus UTF-8, row limit, duplicate exit=2, invalid K, output exit=3 unchanged\n");
    }

    @Test void directoryLinkCannotRedirectInputOrOutput() throws Exception {
        Path root=Files.createDirectories(RECORDS.resolve("T08/link")).toRealPath();
        Path base=Files.createDirectory(root.resolve("case"));
        Path outside=Files.createDirectory(root.resolve("other"));
        Path file=Files.writeString(outside.resolve("ref.csv"),"channel,frame,value\nA,1,1\n");
        Path plan=Files.writeString(base.resolve("plan.csv"),
                "batch_id,experiment_id,ref,sim,tolerance\na,same,alias/ref.csv,alias/ref.csv,0.1\n");
        Path alias=base.resolve("alias");
        boolean windows=java.io.File.separatorChar=='\\';
        if (windows) {
            // NTFS junctions do not require the Windows developer-mode symlink privilege.
            var ps=Path.of(System.getenv("SystemRoot"),"System32","WindowsPowerShell","v1.0","powershell.exe");
            var build=new ProcessBuilder(ps.toString(),"-NoProfile","-NonInteractive","-Command",
                    "$ErrorActionPreference='Stop'; New-Item -ItemType Junction -Path $env:SC_TEST_ALIAS -Target $env:SC_TEST_REAL | Out-Null");
            build.environment().put("SC_TEST_ALIAS",alias.toString());
            build.environment().put("SC_TEST_REAL",outside.toString());
            var p=build.redirectErrorStream(true).redirectOutput(root.resolve("junction.log").toFile()).start();
            try { assertTrue(p.waitFor(10,java.util.concurrent.TimeUnit.SECONDS)); assertEquals(0,p.exitValue()); }
            finally { if(p.isAlive()) p.destroyForcibly(); }
        } else Files.createSymbolicLink(alias,outside);
        try {
            assertTrue(Files.isSameFile(file,alias.resolve("ref.csv")));
            assertThrows(IllegalArgumentException.class,()->BatchPlan.read(plan,1));
            assertThrows(IllegalArgumentException.class,()->BatchPlan.currentSize(alias.resolve("ref.csv")));
            assertThrows(IllegalArgumentException.class,()->BatchPlan.createOutput(alias.resolve("escape")));
            assertFalse(Files.exists(outside.resolve("escape")));
        } finally {
            // Only unlink this newly created test entry, never traverse its target.
            if (Files.isSameFile(alias,outside)) Files.delete(alias);
        }
        assertTrue(Files.exists(file));
        Files.writeString(root.resolve("result.txt"),(windows?"NTFS junction":"directory symlink")
                +" rejected during plan, READ and output validation. Target intact.\n");
    }

    @Test void duplicateDynamicArrivalDoesNotPartiallyAdmit() throws Exception {
        var a=job("a","same","short1","0.10");
        var b=job("b","same","short1","0.10");
        try (var run=new Run("T08/duplicate-live",pools(1,2,4),limits(3,2,3),3,new Probe())) {
            run.add(a);
            assertThrows(IllegalArgumentException.class,()->run.add(b,a));
            run.add(b);
            assertEquals(2,run.finish(0).succeeded());
        }
    }

    @Test void stoppedJobCannotObtainNewWriteAuthorization() throws Exception {
        var spec=job("a","same","short1","0.10");
        var job=new Experiment(spec,RECORDS,3);
        assertTrue(job.authorizeWrite());
        assertFalse(job.authorizeWrite());
        job.stop("TIMEOUT","expired");
        assertTrue(job.diagnostic.contains("already authorized"));
        job.endWrite();
        assertFalse(job.authorizeWrite());
        var probe=new Probe();
        probe.worker=(w,executor)->{
            if(w.stage()==Stage.SNAPSHOT) throw new IOException("injected before snapshot publication");
        };
        try(var run=new Run("T08/before-write",pools(1,1,4),limits(3,2,3),3,probe)) {
            run.add(spec);
            run.finish(4);
            assertTrue(probe.matching(e->e.name().equals("WRITE_AUTHORIZED")).isEmpty());
            assertFalse(Files.exists(run.out.resolve("results/a/same")));
        }
    }
}
