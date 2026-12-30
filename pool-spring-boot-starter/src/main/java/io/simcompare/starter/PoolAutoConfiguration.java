package io.simcompare.starter;

import io.simcompare.pool.PoolRegistry;
import io.simcompare.pool.QueueFactory;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.PayloadApplicationEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.ApplicationEventMulticaster;

import static org.springframework.boot.autoconfigure.condition.SearchStrategy.CURRENT;
import static org.springframework.context.support.AbstractApplicationContext.APPLICATION_EVENT_MULTICASTER_BEAN_NAME;

@AutoConfiguration
public class PoolAutoConfiguration {
    /**
     * Spring rewraps a plain POJO when forwarding it to an ancestor. Even a disabled child can
     * publish such an event. Mark ancestors before creating child singletons, without retaining
     * child contexts or installing pool management in the disabled child.
     */
    @Bean
    static BeanFactoryPostProcessor managedPoolCommandBoundary(ConfigurableApplicationContext context) {
        return factory -> PreparedPoolBoundary.protectAncestors(context);
    }

    static <T> T local(ConfigurableListableBeanFactory factory, Class<T> type) {
        String[] names=factory.getBeanNamesForType(type,true,false);
        if (names.length!=1) throw new IllegalStateException("Expected one local "+type.getSimpleName()
                +", found "+names.length);
        return factory.getBean(names[0],type);
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnBean(value=PoolMarker.class,search=CURRENT)
    @ConditionalOnProperty(prefix = "simcompare.pool", name = "enabled", havingValue = "true", matchIfMissing = true)
    @EnableConfigurationProperties(PoolProperties.class)
    static class Enabled {
        @Bean(destroyMethod = "close")
        @ConditionalOnMissingBean(search=CURRENT)
        PoolRegistry poolRegistry() { return new PoolRegistry(); }

        @Bean
        @ConditionalOnMissingBean(search=CURRENT)
        QueueFactory managedQueueFactory() { return QueueFactory.ARRAY; }

        @Bean
        @ConditionalOnMissingBean(search=CURRENT)
        static ManagedPoolRegistrar managedPoolRegistrar(ConfigurableListableBeanFactory factory) {
            return new ManagedPoolRegistrar(factory);
        }

        @Bean
        @ConditionalOnMissingBean(search=CURRENT)
        LocalPoolControl localPoolControl(ConfigurableListableBeanFactory factory, ConfigurableApplicationContext context) {
            var events=factory.getBean(APPLICATION_EVENT_MULTICASTER_BEAN_NAME, ApplicationEventMulticaster.class);
            // Result listeners are local as well. A parent listener must not affect the child's receipt.
            return new LocalPoolControl(local(factory,PoolRegistry.class),
                    value -> events.multicastEvent(new PayloadApplicationEvent<>(context,value)));
        }
    }
}
