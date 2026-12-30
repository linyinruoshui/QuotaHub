package dev.simcompare.service;

import com.fasterxml.jackson.core.*;
import com.fasterxml.jackson.databind.*;
import dev.simcompare.input.Fields;
import dev.simcompare.persistence.Model.*;
import dev.simcompare.persistence.Requests;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.*;
import java.util.*;

import static dev.simcompare.persistence.Model.*;

@RestController
@RequestMapping("/api/v1")
final class HttpApi {
    private static final ObjectMapper JSON=new ObjectMapper(JsonFactory.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .streamReadConstraints(StreamReadConstraints.builder().maxNestingDepth(8).maxStringLength(1024)
                    .maxNumberLength(32).build()).build())
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private static final System.Logger LOG=System.getLogger(HttpApi.class.getName());
    private final Requests requests;
    private final ObjectStore store;
    private final Limits limits;
    HttpApi(Requests requests,ObjectStore store,Limits limits) {
        this.requests=requests; this.store=store; this.limits=limits;
    }
    private static String owner(HttpServletRequest req) {
        if (req.getAttribute(GateAuth.PRINCIPAL) instanceof String subject) return subject;
        throw new Fault(401,"UNAUTHENTICATED");
    }
    private static String key(HttpServletRequest req) {
        var keys=Collections.list(req.getHeaders("Idempotency-Key"));
        if (keys.size()!=1 || !keys.getFirst().matches("[!-~]{1,128}")) throw bad();
        return keys.getFirst();
    }
    private static String idPath(String id) {
        if (!id.matches("[A-Za-z0-9_-]{1,96}")) throw missing();
        return id;
    }
    private static byte[] body(HttpServletRequest req,String type,int max) throws IOException {
        if (req.getQueryString()!=null || req.getContentType()==null
                || !req.getContentType().split(";",2)[0].trim().equalsIgnoreCase(type)) throw bad();
        if (req.getContentLengthLong()>max) throw tooLarge();
        byte[] bytes=req.getInputStream().readNBytes(max+1);
        if (bytes.length>max) throw tooLarge();
        return bytes;
    }
    private static void fields(JsonNode value,String... allowed) {
        if (value==null || !value.isObject() || value.size()!=allowed.length) throw bad();
        for (String name:allowed) if (!value.hasNonNull(name)) throw bad();
    }
    private static String text(JsonNode object,String name) {
        var value=object.get(name);
        if (value==null || !value.isTextual()) throw bad();
        return value.textValue();
    }
    private static String tolerance(JsonNode value) {
        return Fields.tolerance(text(value,"tolerance")).tolerance().toPlainString();
    }
    private static JsonNode parse(HttpServletRequest req,int cap,String field) throws IOException {
        byte[] bytes=body(req,"application/json",cap);
        try {
            String source=StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
            JsonNode root=JSON.readTree(source);
            fields(root,field);
            return root;
        } catch (JsonProcessingException | CharacterCodingException error) { throw bad(); }
    }
    private static ResponseEntity<Map<String,String>> ack(String field,Binding binding) {
        return ResponseEntity.status(binding.created()?202:200).body(Map.of(field,binding.id()));
    }
    private static ResponseEntity<byte[]> bytes(String name,byte[] bytes) {
        MediaType type=name.endsWith(".csv")?MediaType.parseMediaType("text/csv;charset=UTF-8"):
                MediaType.APPLICATION_OCTET_STREAM;
        return ResponseEntity.ok().contentType(type).contentLength(bytes.length).body(bytes);
    }

    @PostMapping("/files")
    ResponseEntity<Map<String,String>> upload(HttpServletRequest req) throws IOException {
        String principal=owner(req);
        var file=store.upload(body(req,"text/csv",ObjectStore.INPUT_LIMIT));
        requests.remember(principal,file);
        return ResponseEntity.status(201).body(Map.of("fileId",file.id(),"sha256",file.sha()));
    }

    @PostMapping("/batches")
    ResponseEntity<Map<String,String>> batch(HttpServletRequest req) throws IOException {
        String principal=owner(req), idem=key(req);
        var items=parse(req,512<<10,"items").get("items");
        if (!items.isArray() || items.isEmpty()) throw bad();
        if (items.size()>Math.min(limits.maxRows(),512)) throw tooLarge();
        var values=new ArrayList<Item>();
        var names=new HashSet<String>();
        for (var item:items) {
            fields(item,"experimentId","refFileId","simFileId","tolerance","shardKeys");
            var name=new BatchPlan.Key("request",text(item,"experimentId")).experiment();
            if (!names.add(name.toLowerCase(Locale.ROOT))) throw bad();
            var k=item.get("shardKeys");
            if (!k.isIntegralNumber() || !k.canConvertToInt()) throw bad();
            String a=text(item,"refFileId"), b=text(item,"simFileId");
            if (!a.matches("[A-Za-z0-9_-]{1,96}") || !b.matches("[A-Za-z0-9_-]{1,96}")) throw bad();
            values.add(new Item(name,a,b,tolerance(item),Limits.shardSize(k.intValue())));
        }
        return ack("batchId",requests.batch(principal,idem,values,Math.min(1L<<20,limits.pairBytes())));
    }

    @GetMapping("/batches/{id}") BatchView batch(@PathVariable String id,HttpServletRequest req) {
        return requests.batch(owner(req),idPath(id));
    }
    @GetMapping("/jobs/{id}") ItemView job(@PathVariable String id,HttpServletRequest req) {
        return requests.job(owner(req),idPath(id));
    }
    @PostMapping("/snapshots/{id}/reports")
    ResponseEntity<Map<String,String>> rescore(@PathVariable String id,HttpServletRequest req) throws IOException {
        return ack("reportId",requests.rescore(owner(req),key(req),idPath(id),tolerance(parse(req,4096,"tolerance"))));
    }
    @GetMapping("/reports/{id}") ReportView report(@PathVariable String id,HttpServletRequest req) {
        return requests.report(owner(req),idPath(id));
    }
    @GetMapping("/snapshots/{id}/files/{name}")
    ResponseEntity<byte[]> snapshot(@PathVariable String id,@PathVariable String name,HttpServletRequest req) throws IOException {
        if (!ObjectStore.SNAP.contains(name)) throw missing();
        return bytes(name,store.download(requests.snapshot(owner(req),idPath(id)),ObjectStore.SNAP,name));
    }
    @GetMapping("/reports/{id}/files/{name}")
    ResponseEntity<byte[]> reportFile(@PathVariable String id,@PathVariable String name,HttpServletRequest req) throws IOException {
        if (!ObjectStore.REPORT.contains(name)) throw missing();
        return bytes(name,store.download(requests.result(owner(req),idPath(id)),ObjectStore.REPORT,name));
    }
    @GetMapping("/snapshots/{id}/replay")
    ResponseEntity<byte[]> replay(@PathVariable String id,HttpServletRequest req) throws IOException {
        var pointer=requests.snapshot(owner(req),idPath(id));
        var inputs=req.getParameterMap();
        if (!inputs.keySet().equals(Set.of("channel","frame","radius")) ||
                inputs.values().stream().anyMatch(arr -> arr.length!=1 || arr[0].length()>64)) throw bad();
        return bytes("replay.csv",store.replay(pointer,Fields.key(req.getParameter("channel"),
                req.getParameter("frame")),Fields.radius(req.getParameter("radius"))));
    }

    @ExceptionHandler(Fault.class)
    ResponseEntity<?> rejected(Fault problem) { return ResponseEntity.status(problem.status).body(Map.of("code",problem.getMessage())); }
    @ExceptionHandler(IllegalArgumentException.class)
    ResponseEntity<?> invalid() { return rejected(bad()); }
    @ExceptionHandler(Exception.class)
    ResponseEntity<?> failure(Exception cause) {
        String trace=id("x");
        String code=cause instanceof IOException?"OBJECT_UNREADABLE":"TEMPORARY_FAILURE";
        LOG.log(System.Logger.Level.ERROR,"HTTP {0} trace={1} type={2}",code,trace,cause.getClass().getSimpleName());
        return ResponseEntity.status(cause instanceof IOException?500:503).body(Map.of("code",code,"traceId",trace));
    }
}
