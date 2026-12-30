import java.util.concurrent.CancellationException;

/**
 * Invoke the original probe methods. PoolProbe.main assumes get() either returns or times out.
 * Correct cancellation is the third outcome: require it and still run the other two original probes.
 */
public final class ProbeChecks {
    public static void main(String[] args) throws Exception {
        for (int attempt=0;attempt<20;attempt++) PoolProbe.resizing();
        System.out.println("resizing stress=20/20 each 8 tasks once, fixed queue, zero-core task ok");
        try {
            PoolProbe.fallback();
            throw new AssertionError("The removed Future was not cancelled");
        } catch (CancellationException expected) {
            System.out.println("future get="+expected.getClass().getSimpleName());
        }
        PoolProbe.hierarchy();
        PoolProbe.observerFailure();
    }
}
