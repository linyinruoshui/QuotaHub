package dev.simcompare.service;

import dev.simcompare.persistence.Database.Config;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.filter.OncePerRequestFilter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;

/** Loopback acceptance only. Credentials stay in the environment and never form an owner ID. */
final class GateAuth extends OncePerRequestFilter {
    static final String PRINCIPAL=GateAuth.class.getName()+".subject";
    private final byte[] first, second;
    private final AtomicBoolean open=new AtomicBoolean(true);

    GateAuth() {
        String a=Config.required("SC_GATE_TOKEN_A"), b=Config.required("SC_GATE_TOKEN_B");
        if (a.equals(b) || a.length()>256 || b.length()>256 || !a.matches("[!-~]+") || !b.matches("[!-~]+"))
            throw new IllegalStateException("Invalid local gate identities");
        first=("Bearer "+a).getBytes(StandardCharsets.US_ASCII);
        second=("Bearer "+b).getBytes(StandardCharsets.US_ASCII);
    }

    void stopAdmission() { open.set(false); }

    @Override protected void doFilterInternal(HttpServletRequest req,HttpServletResponse res,FilterChain chain)
            throws IOException, ServletException {
        var values=Collections.list(req.getHeaders("Authorization"));
        byte[] supplied=(values.size()==1 ? values.getFirst():"").getBytes(StandardCharsets.ISO_8859_1);
        boolean left=MessageDigest.isEqual(first,supplied), right=MessageDigest.isEqual(second,supplied);
        res.setHeader("Cache-Control","no-store");
        res.setHeader("X-Content-Type-Options","nosniff");
        if (!left && !right) { error(res,401,"UNAUTHENTICATED"); return; }
        if ("POST".equals(req.getMethod()) && !open.get()) { error(res,503,"CLOSING"); return; }
        req.setAttribute(PRINCIPAL,left?"client_a":"client_b");
        chain.doFilter(req,res);
    }

    static void error(HttpServletResponse res,int status,String code) throws IOException {
        res.setStatus(status);
        res.setContentType("application/json");
        res.getOutputStream().write(("{\"code\":\""+code+"\"}").getBytes(StandardCharsets.UTF_8));
    }
}
