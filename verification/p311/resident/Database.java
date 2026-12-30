package dev.simcompare.persistence;
import java.util.*;
import java.util.function.*;
import java.lang.reflect.Proxy;
import java.io.*;
import java.sql.*;
import com.fasterxml.jackson.databind.*;
import org.springframework.jdbc.core.*;
/** Independent test adapter. Original SQL sent to an in-memory projection, never a real MySQL driver. */
public final class Database implements AutoCloseable {
 public record Config(String fake) {public static String required(String k){return k;}}
 public final Access scheduler, pulse;
 public static final class Access {
  public final JdbcTemplate sql;
  Access(JdbcTemplate sql){this.sql=sql;}
  public <T>T call(Supplier<T> run) { synchronized(sql){try{return run.get();}catch(RuntimeException e){e.printStackTrace(); throw e;}} }
 }
 static <T>T one(List<T> values){if(values.size()!=1)throw new AssertionError();return values.getFirst();}
 static void exactly(int n){if(n!=1)throw new AssertionError("count="+n);}
 static long cursor(Access db) {return db.sql.queryForObject("SELECT turn_no FROM sc_dispatch WHERE lane_id=1 FOR UPDATE",Long.class);}
 static long advance(Access db,long old){exactly(db.sql.update("UPDATE sc_dispatch SET turn_no=turn_no+1 WHERE lane_id=1 AND turn_no=?",old));return old+1;}
 final Process process;
 public final Probe metadata;
 public Database(String python, String script)throws IOException{
  process=new ProcessBuilder(python,"-u",script).redirectError(ProcessBuilder.Redirect.INHERIT).start();
  metadata=new Probe(process);scheduler=new Access(metadata);pulse=new Access(metadata);
 }
 public void close(){process.destroy();}
 public static final class Probe extends JdbcTemplate{
  final BufferedReader in;
  final PrintWriter out;
  final ObjectMapper codec=new ObjectMapper();
  public int excluded;
  Probe(Process process) {in=process.inputReader();out=new PrintWriter(process.getOutputStream(),true);}
  public synchronized JsonNode run(String sql,Object... args){
    try{
      if(sql.contains("q.job_id NOT IN") && Arrays.asList(args).contains("job"))excluded++;
      out.println(codec.writeValueAsString(new Object[]{sql,args}));
      JsonNode data=codec.readTree(in.readLine());
      if(data.has("error"))throw new AssertionError(data.toString());
      return data;
    }catch(Exception e){throw new AssertionError(e);}
  }
  @Override public int update(String sql,Object...args){return run(sql,args).asInt();}
  @Override public <T>List<T> queryForList(String sql,Class<T> type,Object...args){
    List<T> list=new ArrayList<>();
    for(JsonNode row:run(sql,args))list.add(codec.convertValue(row.elements().next(),type));
    return list;
  }
  @Override public <T>T queryForObject(String sql,Class<T> type){return one(queryForList(sql,type,new Object[]{}));}
  @Override public <T>T queryForObject(String sql,Class<T> type,Object...args){return one(queryForList(sql,type,args));}
  @Override public <T>List<T> query(String sql,RowMapper<T> mapper){ return query(sql,mapper,new Object[0]); }
  @Override public <T>List<T> query(String sql,RowMapper<T> mapper,Object...args){
    List<T> list=new ArrayList<>();
    for(JsonNode row:run(sql,args)){
      ResultSet rs=(ResultSet)Proxy.newProxyInstance(getClass().getClassLoader(),new Class[]{ResultSet.class},(p,m,a)->{
        JsonNode col;
        if(a[0] instanceof String name)col=row.get(name);
        else{var it=row.elements();for(int i=1;i<(Integer)a[0];i++)it.next();col=it.next();}
        if(col==null)throw new AssertionError("Missing column "+a[0]);
        return switch(m.getName()){
          case "getString" -> col.isNull()?null:col.asText();case "getLong" -> col.asLong();
          case "getInt" -> col.asInt();case "getBoolean" -> col.asInt()!=0;
          default -> throw new AssertionError(m);};
      });
      try{list.add(mapper.mapRow(rs,list.size()));}catch(SQLException e){throw new AssertionError(e);}
    }return list;
  }
 }
}
