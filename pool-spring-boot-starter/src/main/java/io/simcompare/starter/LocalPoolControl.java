package io.simcompare.starter;

import io.simcompare.pool.PoolChange;
import io.simcompare.pool.PoolRegistry;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.ApplicationEvent;
import org.springframework.context.event.ContextRefreshedEvent;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.event.EventListener;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

public final class LocalPoolControl implements ApplicationContextAware {
    public enum Notification { DELIVERED, FAILED }
    public record Receipt(PoolChange.Result result, Notification notification, String notificationError) {}

    /** Unlike a bare POJO, the exact target survives Spring's forwarding to a parent context. */
    public static final class Command extends ApplicationEvent {
        private final PoolChange request;
        private Command(LocalPoolControl target,PoolChange request) {
            super(target);
            this.request=Objects.requireNonNull(request);
        }
        public PoolChange request() { return request; }
    }

    private final PoolRegistry registry;
    private final ApplicationEventPublisher publisher;
    private final AtomicReference<Receipt> last=new AtomicReference<>();
    private final AtomicReference<Receipt> lastFailure=new AtomicReference<>();
    private final AtomicLong notificationFailures=new AtomicLong();
    private final AtomicLong ignoredUntargeted=new AtomicLong();
    private volatile boolean targetRequired;
    private volatile ApplicationContext home;

    public LocalPoolControl(PoolRegistry registry, ApplicationEventPublisher publisher) {
        this.registry = Objects.requireNonNull(registry);
        this.publisher = Objects.requireNonNull(publisher);
    }

    /** Rejects inherited lookups when this context is unmarked or disabled. */
    public static LocalPoolControl local(ConfigurableApplicationContext context) {
        return PoolAutoConfiguration.local(context.getBeanFactory(),LocalPoolControl.class);
    }

    void requireTarget() { targetRequired=true; }

    @Override public void setApplicationContext(ApplicationContext context) { home=context; }

    // A plain, already refreshed Spring child may not import Boot auto-configuration at all.
    @EventListener public void onRefresh(ContextRefreshedEvent event) {
        if (home!=null && event.getApplicationContext()!=home) requireTarget();
    }

    public Command command(PoolChange request) { return new Command(this,request); }

    @EventListener public void onCommand(Command command) {
        if (command.getSource()==this) apply(command.request());
    }

    /** Retain the P2 single-context API. An ancestor cannot identify the origin of a raw payload. */
    @EventListener public void onChange(PoolChange request) {
        if (targetRequired) { ignoredUntargeted.incrementAndGet(); return; }
        apply(request);
    }

    public long ignoredUntargeted() { return ignoredUntargeted.get(); }
    public long notificationFailures() { return notificationFailures.get(); }
    public Optional<Receipt> lastReceipt() { return Optional.ofNullable(last.get()); }
    public Optional<Receipt> lastNotificationFailure() { return Optional.ofNullable(lastFailure.get()); }

    /** Existing callers still get the actual configuration outcome, never a listener exception. */
    public PoolChange.Result apply(PoolChange request) { return applyWithReceipt(request).result(); }

    public Receipt applyWithReceipt(PoolChange request) {
        PoolChange.Result result=registry.change(request);
        Receipt receipt;
        // Exactly one update, followed by a separate synchronous notification outside all pool locks.
        try {
            publisher.publishEvent(result);
            receipt=new Receipt(result,Notification.DELIVERED,"");
        } catch (RuntimeException failure) {
            receipt=new Receipt(result,Notification.FAILED,failure.toString());
            lastFailure.set(receipt);
            notificationFailures.incrementAndGet();
            System.getLogger(LocalPoolControl.class.getName()).log(System.Logger.Level.WARNING,
                    "Pool "+request.poolId()+" change="+result.status()+", notification failed",failure);
        }
        last.set(receipt);
        return receipt;
    }
}
