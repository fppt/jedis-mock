package com.github.fppt.jedismock.comparisontests;

import com.github.fppt.jedismock.RedisContainer;
import com.github.fppt.jedismock.RedisServer;
import org.atpfivt.elara.api.ComparisonContext;
import org.atpfivt.elara.api.ComparisonSource;
import org.atpfivt.elara.api.Variant;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.ExtensionContext.Namespace;
import org.junit.jupiter.api.extension.ExtensionContext.Store;
import org.junit.jupiter.api.extension.ParameterContext;
import org.junit.jupiter.api.extension.ParameterResolver;
import org.junit.jupiter.api.extension.support.TypeBasedParameterResolver;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;

import java.io.IOException;
import java.util.List;

public final class KeyValueStore implements ComparisonSource<KeyValueStore.Implementation>,
        BeforeAllCallback, BeforeEachCallback, AfterEachCallback {
    private static final Namespace NAMESPACE = Namespace.create(KeyValueStore.class);
    private static final int REDIS_PORT = 6379;
    private static final int MOCK_TIMEOUT_MS = 1_000_000;

    public enum Implementation implements Variant {
        JEDIS_MOCK("jedis-mock"),
        REDIS("redis"),
        VALKEY("valkey");

        private final String testName;

        Implementation(String testName) {
            this.testName = testName;
        }

        @Override
        public String testName() {
            return testName;
        }
    }

    @Override
    public Class<Implementation> variantType() {
        return Implementation.class;
    }

    @Override
    public void beforeAll(ExtensionContext context) throws IOException {
        var store = context.getStore(NAMESPACE);
        startContainer(store, Implementation.REDIS, new RedisContainer());
        startContainer(store, Implementation.VALKEY, new GenericContainer<>("valkey/valkey:9.1-alpine"));

        var mock = RedisServer.newRedisServer().start();
        store.put(RedisServer.class, (AutoCloseable) mock::stop);
        store.put(Implementation.JEDIS_MOCK, new HostAndPort(mock.getHost(), mock.getBindPort()));
    }

    @Override
    public void beforeEach(ExtensionContext context) {
        var implementation = Implementation.class.cast(ComparisonContext.variant(context).orElseThrow());
        jedis(context, implementation).flushAll();
    }

    @Override
    public void afterEach(ExtensionContext context) {
        var store = context.getStore(NAMESPACE);
        var jedis = store.get(Jedis.class, Jedis.class);
        boolean deadlocked = context.getExecutionException().map(Throwable::getMessage)
                .filter(message -> message.startsWith(TestErrorMessages.DEADLOCK_ERROR_MESSAGE)).isPresent();
        if (jedis != null && !deadlocked) {
            jedis.resetState();
        }
    }

    @Override
    public List<ParameterResolver> parameterResolvers(Implementation implementation) {
        return List.of(new TypeBasedParameterResolver<Jedis>() {
            @Override
            public Jedis resolveParameter(ParameterContext parameter, ExtensionContext context) {
                return jedis(context, implementation);
            }
        }, new TypeBasedParameterResolver<HostAndPort>() {
            @Override
            public HostAndPort resolveParameter(ParameterContext parameter, ExtensionContext context) {
                return address(context, implementation);
            }
        });
    }

    private static void startContainer(Store store, Implementation implementation, GenericContainer<?> container) {
        store.put(List.of(GenericContainer.class, implementation), container);
        container.withExposedPorts(REDIS_PORT).start();
        store.put(implementation, new HostAndPort(container.getHost(), container.getMappedPort(REDIS_PORT)));
    }

    private static HostAndPort address(ExtensionContext context, Implementation implementation) {
        return ComparisonContext.classContext(context).getStore(NAMESPACE).get(implementation, HostAndPort.class);
    }

    private static Jedis jedis(ExtensionContext context, Implementation implementation) {
        return context.getStore(NAMESPACE).computeIfAbsent(Jedis.class, ignored -> {
            var address = address(context, implementation);
            return implementation == Implementation.JEDIS_MOCK
                    ? new Jedis(address.getHost(), address.getPort(), MOCK_TIMEOUT_MS)
                    : new Jedis(address.getHost(), address.getPort());
        }, Jedis.class);
    }
}
