package io.simcompare.starter;

import org.springframework.boot.context.event.ApplicationPreparedEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.Ordered;

/** Installed by Boot even if the child has no marker or disables its local managed pools. */
public final class PreparedPoolBoundary implements ApplicationListener<ApplicationPreparedEvent>, Ordered {
    @Override public int getOrder() { return Ordered.HIGHEST_PRECEDENCE; }

    @Override public void onApplicationEvent(ApplicationPreparedEvent event) {
        protectAncestors(event.getApplicationContext());
    }

    static void protectAncestors(ConfigurableApplicationContext child) {
        for (var parent = child.getParent(); parent != null; parent = parent.getParent()) {
            parent.getBeansOfType(LocalPoolControl.class, false, false).values()
                    .forEach(LocalPoolControl::requireTarget);
        }
    }
}
