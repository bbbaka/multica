package ai.multica.server.storage;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;

/**
 * Spring configuration producing the primary {@link ObjectStorage} bean:
 * {@link S3ObjectStorage} when {@code S3_BUCKET} is non-blank, otherwise {@link LocalObjectStorage}.
 */
@Configuration
public class StorageConfiguration {
    @Bean
    @Primary
    public ObjectStorage objectStorage(Environment env) {
        String bucket = env.getProperty("S3_BUCKET", "");
        if (!bucket.isBlank()) {
            return S3ObjectStorage.fromEnvironment(env);
        }
        return LocalObjectStorage.fromEnvironment(env);
    }
}
