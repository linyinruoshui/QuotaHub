package dev.simcompare.persistence;

/**
 * No-op observer in the shipping server. Test code can instrument transaction boundaries and
 * workers via constructor injection. A point inside a transaction must never perform blocking I/O.
 */
public interface Checkpoints {
    Checkpoints NONE=new Checkpoints() {};
    default void hit(String point,String job,String ticket,int slot) {}
    default boolean permitted(String action) { return true; }
    default void claimed(Work.Lease lease) {}
    default void input(Work.Lease lease) throws java.io.IOException {}
    default void flushed(Work.Ticket io,String plan,java.util.List<Work.Slice> slices) {}
    default void reported(Work.Ticket ticket,String report,String snapshot,Work.ObjectRef object) {}
    default void submitted(Work.Ticket ticket) {}
    default void hit(String point,String id) { hit(point,id,"",-1); }
}
