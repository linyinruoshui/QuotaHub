package io.simcompare.starter;

import io.simcompare.pool.ManagedExecutor;
import io.simcompare.pool.PoolRegistry;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.BeanCreationException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.AnnotatedElementUtils;

import java.util.concurrent.ExecutorService;

/** Look up method metadata too: a @Bean factory often declares only a supertype. */
public final class ManagedPoolRegistrar implements BeanPostProcessor, Ordered {
    private final ConfigurableListableBeanFactory beans;
    ManagedPoolRegistrar(ConfigurableListableBeanFactory beans) { this.beans = beans; }

    @Override public int getOrder() { return Ordered.LOWEST_PRECEDENCE; }

    @Override public Object postProcessAfterInitialization(Object bean, String name) {
        if (!beans.containsLocalBean(name)) return bean;
        ManagedPool declared = null;
        if (beans.containsBeanDefinition(name) &&
                beans.getMergedBeanDefinition(name) instanceof RootBeanDefinition definition) {
            var factory = definition.getResolvedFactoryMethod();
            if (factory != null) declared = AnnotatedElementUtils.findMergedAnnotation(factory, ManagedPool.class);
        }
        if (declared == null) declared = beans.findAnnotationOnBean(name, ManagedPool.class, false);
        ManagedPool type = AnnotatedElementUtils.findMergedAnnotation(AopUtils.getTargetClass(bean), ManagedPool.class);
        if (declared == null && type == null) return bean;
        String id = (declared != null ? declared : type).value();
        try {
            if (id.isBlank()) throw new IllegalArgumentException("Blank managed pool id");
            if (type != null && !id.equals(type.value())) throw new IllegalArgumentException("Conflicting pool ids");
            if (!(bean instanceof ManagedExecutor executor) || AopUtils.isAopProxy(bean)) {
                throw new IllegalArgumentException("Expected an unproxied ManagedExecutor");
            }
            if (!beans.isSingleton(name)) throw new IllegalArgumentException("Expected a singleton pool");
            var config = PoolAutoConfiguration.local(beans,PoolProperties.class);
            if (config.specs().containsKey(id) && !config.spec(id).equals(executor.spec())) {
                throw new IllegalArgumentException("Bean differs from the configured specification");
            }
            PoolAutoConfiguration.local(beans,PoolRegistry.class).register(id, executor);
            return bean;
        } catch (RuntimeException failure) {
            // A bean that fails initialization has no registered Spring destruction callback yet.
            try {
                if (bean instanceof ManagedExecutor executor) executor.close();
                else if (bean instanceof ExecutorService service) service.shutdownNow();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw new BeanCreationException(name, "Invalid @ManagedPool id='" + id + "': " + failure.getMessage(), failure);
        }
    }
}
