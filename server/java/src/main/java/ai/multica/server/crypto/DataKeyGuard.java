package ai.multica.server.crypto;

import jakarta.annotation.PreDestroy;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;

/** Validate before any server or worker starts and retire unconfigured replicas when encryption is enabled. */
@Component
final class DataKeyGuard implements SmartInitializingSingleton {
    private static final Logger LOG = LoggerFactory.getLogger(DataKeyGuard.class);
    private final AgentSecretCodec codec;
    private final ConfigurableApplicationContext context;
    private final boolean active;
    private ScheduledExecutorService watcher;

    DataKeyGuard(AgentSecretCodec codec, ConfigurableApplicationContext context, Environment env) {
        this.codec = codec;
        this.context = context;
        active = env.getProperty("MULTICA_JAVA_PRIMARY", Boolean.class, false)
                || env.getProperty("MULTICA_JAVA_WORKERS", Boolean.class, false);
    }

    @Override
    public void afterSingletonsInstantiated() {
        if (!active) return;
        codec.validateStartupState();
        if (codec.isConfigured()) return;
        watcher = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().name("data-key-watch").factory());
        watcher.scheduleWithFixedDelay(this::check, 5, 5, TimeUnit.MINUTES);
    }

    void check() {
        try {
            if (!active || codec.isConfigured() || !codec.checkForKeyActivation()) return;
        } catch (DataAccessException unavailable) {
            LOG.warn("Data key watch could not read the key table. Retrying on the next interval.");
            return;
        }
        LOG.error("Data keys appeared without {}. Draining this replica.", DataKeyKeyring.ENV_KMS_KEY_ID);
        context.close();
    }

    @PreDestroy
    void stop() {
        if (watcher != null) watcher.shutdown();
    }
}
