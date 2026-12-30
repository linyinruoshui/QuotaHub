package io.simcompare.starter;

import org.springframework.context.annotation.Import;
import java.lang.annotation.*;

@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
@Documented
@Import(PoolMarker.class)
public @interface EnableManagedPools {}
