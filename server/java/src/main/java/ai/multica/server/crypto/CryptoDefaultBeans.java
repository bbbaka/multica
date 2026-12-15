package ai.multica.server.crypto;

import java.time.Duration;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.simple.JdbcClient;
import software.amazon.awssdk.services.kms.KmsClient;

/**
 * Deferred default bean definitions imported by {@link CryptoConfiguration} after user and test configurations.
 */
class CryptoDefaultBeans {
    @Bean
    @Conditional(CryptoConfiguration.KmsConfigured.class)
    @ConditionalOnMissingBean(DataKeyUnwrapper.class)
    public DataKeyUnwrapper dataKeyUnwrapper(Environment env, ObjectProvider<KmsClient> kmsClientProvider) {
        String kmsKeyId = env.getProperty(DataKeyUnwrapper.ENV_KMS_KEY_ID, "").strip();
        KmsClient existing = kmsClientProvider.getIfAvailable();
        if (existing != null) {
            return DataKeyUnwrapper.awsKms(existing, kmsKeyId, false);
        }
        return DataKeyUnwrapper.awsKms(env, kmsKeyId);
    }

    @Bean
    @Conditional(CryptoConfiguration.KmsConfigured.class)
    @ConditionalOnMissingBean(DataKeyKeyring.class)
    public DataKeyKeyring dataKeyKeyring(JdbcClient jdbc, DataKeyUnwrapper unwrapper, Environment env) {
        Duration reloadInterval = DataKeyKeyring.parseReloadInterval(
                env.getProperty(DataKeyKeyring.ENV_RELOAD_INTERVAL, ""));
        return new DataKeyKeyring(jdbc, unwrapper, reloadInterval);
    }
}
