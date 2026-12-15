package ai.multica.server.crypto;

import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.DeferredImportSelector;
import org.springframework.context.annotation.Import;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.core.type.AnnotationMetadata;

/**
 * Spring configuration registering default {@link DataKeyUnwrapper} and {@link DataKeyKeyring} beans
 * when {@code MULTICA_DATA_KEY_KMS_KEY_ID} is non-blank, deferring after user and test configurations
 * so custom {@link DataKeyUnwrapper} or {@link DataKeyKeyring} beans cleanly override the defaults.
 */
@Configuration
@Import(CryptoConfiguration.DefaultBeansSelector.class)
public class CryptoConfiguration {
    /**
     * Matches when {@code MULTICA_DATA_KEY_KMS_KEY_ID} is set to a non-blank KMS key ID or ARN.
     */
    public static final class KmsConfigured implements Condition {
        @Override
        public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
            return !context.getEnvironment()
                    .getProperty(DataKeyUnwrapper.ENV_KMS_KEY_ID, "")
                    .isBlank();
        }
    }

    static final class DefaultBeansSelector implements DeferredImportSelector {
        @Override
        public String[] selectImports(AnnotationMetadata importingClassMetadata) {
            return new String[] {CryptoDefaultBeans.class.getName()};
        }
    }
}
