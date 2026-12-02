package com.github.fppt.jedismock.comparisontests;

import com.github.fppt.jedismock.comparisontests.KeyValueStore.Implementation;
import org.atpfivt.elara.api.SkipMarker;

import java.lang.annotation.ElementType;
import java.lang.annotation.Repeatable;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Skips one implementation of a comparison test. */
@SkipMarker
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
@Repeatable(Skip.Container.class)
public @interface Skip {
    Implementation value();

    String description();

    @Retention(RetentionPolicy.RUNTIME)
    @Target(ElementType.METHOD)
    @interface Container {
        Skip[] value();
    }
}
