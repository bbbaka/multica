package ai.multica.server.crypto;

import java.net.URI;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import org.springframework.core.env.Environment;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.regions.providers.DefaultAwsRegionProviderChain;
import software.amazon.awssdk.services.kms.KmsClient;
import software.amazon.awssdk.services.kms.KmsClientBuilder;
import software.amazon.awssdk.services.kms.model.DecryptRequest;
import software.amazon.awssdk.services.kms.model.DecryptResponse;

/**
 * Unwraps a KMS-encrypted 256-bit data encryption key from {@code data_encryption_key.wrapped_key}.
 */
@FunctionalInterface
public interface DataKeyUnwrapper extends AutoCloseable {
    String ENV_KMS_KEY_ID = "MULTICA_DATA_KEY_KMS_KEY_ID";
    String ENCRYPTION_CONTEXT_PURPOSE = "multica:purpose";
    String ENCRYPTION_CONTEXT_KEY_ID = "multica:key_id";
    String PURPOSE_DATA_KEY = "data-encryption-key";
    int KEY_SIZE = 32;

    /**
     * Unwraps {@code wrappedKey} for row {@code keyId} and returns the raw 32-byte AES-256 key.
     */
    byte[] unwrap(int keyId, byte[] wrappedKey);

    @Override
    default void close() {}

    /**
     * Builds the KMS encryption context bound to data key {@code keyId}.
     */
    static Map<String, String> encryptionContext(int keyId) {
        return Map.of(
                ENCRYPTION_CONTEXT_PURPOSE, PURPOSE_DATA_KEY,
                ENCRYPTION_CONTEXT_KEY_ID, Integer.toString(keyId));
    }

    /**
     * Builds the default AWS {@link KmsClient}-backed unwrapper from Spring {@link Environment}.
     */
    static DataKeyUnwrapper awsKms(Environment env) {
        Objects.requireNonNull(env, "env");
        return awsKms(env, env.getProperty(ENV_KMS_KEY_ID, ""));
    }

    /**
     * Builds an AWS {@link KmsClient}-backed unwrapper pinned to {@code kmsKeyId}, reading
     * {@code AWS_ENDPOINT_URL}, {@code AWS_REGION}, {@code S3_REGION}, and optional static credentials
     * from Spring {@link Environment}.
     */
    static DataKeyUnwrapper awsKms(Environment env, String kmsKeyId) {
        Objects.requireNonNull(env, "env");
        return awsKms(key -> env.getProperty(key, ""), kmsKeyId);
    }

    /**
     * Builds an AWS {@link KmsClient}-backed unwrapper pinned to {@code kmsKeyId} using {@code envLookup}.
     */
    static DataKeyUnwrapper awsKms(Function<String, String> envLookup, String kmsKeyId) {
        return awsKms(envLookup, kmsKeyId, null);
    }

    /**
     * Builds an AWS {@link KmsClient}-backed unwrapper with an explicit {@link software.amazon.awssdk.http.SdkHttpClient}.
     */
    static DataKeyUnwrapper awsKms(
            Function<String, String> envLookup,
            String kmsKeyId,
            software.amazon.awssdk.http.SdkHttpClient httpClient) {
        Objects.requireNonNull(envLookup, "envLookup");
        String pinnedKeyId = requireKmsKeyId(kmsKeyId);
        KmsClient client = buildKmsClient(envLookup, pinnedKeyId, httpClient);
        return awsKms(client, pinnedKeyId, true);
    }

    /**
     * Wraps an existing {@link KmsClient} without closing it on {@link #close()}.
     */
    static DataKeyUnwrapper awsKms(KmsClient kmsClient, String kmsKeyId) {
        return awsKms(kmsClient, kmsKeyId, false);
    }

    /**
     * Wraps an existing {@link KmsClient}, optionally closing it when this unwrapper is closed.
     */
    static DataKeyUnwrapper awsKms(KmsClient kmsClient, String kmsKeyId, boolean closeClient) {
        Objects.requireNonNull(kmsClient, "kmsClient");
        String pinnedKeyId = requireKmsKeyId(kmsKeyId);
        return new DataKeyUnwrapper() {
            @Override
            public byte[] unwrap(int keyId, byte[] wrappedKey) {
                if (wrappedKey == null || wrappedKey.length == 0) {
                    throw new DataKeyException("datakey: data key " + keyId + " has no wrapped key");
                }
                DecryptResponse response;
                try {
                    response = kmsClient.decrypt(DecryptRequest.builder()
                            .keyId(pinnedKeyId)
                            .ciphertextBlob(SdkBytes.fromByteArray(wrappedKey))
                            .encryptionContext(encryptionContext(keyId))
                            .build());
                } catch (SdkException e) {
                    throw new DataKeyException("datakey: KMS Decrypt of data key " + keyId + " failed", e);
                }
                if (response == null || response.plaintext() == null) {
                    throw new DataKeyException("datakey: KMS Decrypt of data key " + keyId + " returned no plaintext");
                }
                byte[] plaintext = response.plaintext().asByteArray();
                if (plaintext.length != KEY_SIZE) {
                    int actualLength = plaintext.length;
                    Arrays.fill(plaintext, (byte) 0);
                    throw new DataKeyException(
                            "datakey: data key " + keyId + " must be " + KEY_SIZE + " bytes, got " + actualLength);
                }
                return plaintext;
            }

            @Override
            public void close() {
                if (closeClient) {
                    kmsClient.close();
                }
            }
        };
    }

    /**
     * Builds an AWS {@link KmsClient} honoring {@code AWS_ENDPOINT_URL}, {@code AWS_REGION},
     * and {@code S3_REGION} when configured.
     */
    static KmsClient buildKmsClient(Function<String, String> envLookup, String kmsKeyId) {
        return buildKmsClient(envLookup, kmsKeyId, null);
    }

    static KmsClient buildKmsClient(
            Function<String, String> envLookup,
            String kmsKeyId,
            software.amazon.awssdk.http.SdkHttpClient httpClient) {
        KmsClientBuilder builder = KmsClient.builder();
        if (httpClient != null) {
            builder.httpClient(httpClient);
        }

        String endpoint = firstNonBlank(envLookup, "AWS_ENDPOINT_URL_KMS", "AWS_ENDPOINT_URL");
        if (!endpoint.isEmpty()) {
            builder.endpointOverride(URI.create(endpoint));
        }

        String region = firstNonBlank(envLookup, "AWS_REGION", "AWS_DEFAULT_REGION", "S3_REGION");
        if (region.isEmpty()) {
            region = arnRegion(kmsKeyId);
        }
        if (!region.isEmpty()) {
            builder.region(Region.of(region));
        } else {
            try {
                Region resolved = DefaultAwsRegionProviderChain.builder().build().getRegion();
                if (resolved != null) {
                    builder.region(resolved);
                }
            } catch (SdkClientException e) {
                if (!endpoint.isEmpty()) {
                    builder.region(Region.US_EAST_1);
                }
            }
        }

        String accessKeyId = lookup(envLookup, "AWS_ACCESS_KEY_ID");
        String secretAccessKey = lookup(envLookup, "AWS_SECRET_ACCESS_KEY");
        if (!accessKeyId.isEmpty() && !secretAccessKey.isEmpty()) {
            String sessionToken = lookup(envLookup, "AWS_SESSION_TOKEN");
            if (!sessionToken.isEmpty()) {
                builder.credentialsProvider(StaticCredentialsProvider.create(
                        AwsSessionCredentials.create(accessKeyId, secretAccessKey, sessionToken)));
            } else {
                builder.credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(accessKeyId, secretAccessKey)));
            }
        } else {
            builder.credentialsProvider(DefaultCredentialsProvider.builder().build());
        }

        return builder.build();
    }

    private static String requireKmsKeyId(String kmsKeyId) {
        String trimmed = kmsKeyId == null ? "" : kmsKeyId.strip();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("datakey: " + ENV_KMS_KEY_ID + " must not be blank");
        }
        return trimmed;
    }

    private static String firstNonBlank(Function<String, String> envLookup, String... keys) {
        for (String key : keys) {
            String val = lookup(envLookup, key);
            if (!val.isEmpty()) {
                return val;
            }
        }
        return "";
    }

    private static String lookup(Function<String, String> envLookup, String key) {
        String raw = envLookup.apply(key);
        return raw == null ? "" : raw.strip();
    }

    private static String arnRegion(String kmsKeyId) {
        if (kmsKeyId != null && kmsKeyId.startsWith("arn:")) {
            String[] parts = kmsKeyId.split(":", 6);
            if (parts.length >= 4 && !parts[3].isBlank()) {
                return parts[3].strip();
            }
        }
        return "";
    }
}
