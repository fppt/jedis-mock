package com.github.fppt.jedismock.comparisontests;

import org.atpfivt.elara.api.ComparisonTest;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/** Runs a comparison test against the backends supplied by {@link KeyValueStore}. */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
@ComparisonTest(KeyValueStore.class)
public @interface KeyValueStoresComparisonTest {
}
