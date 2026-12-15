package ai.multica.server.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.http.ExecutableHttpRequest;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.HttpExecuteResponse;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpRequest;
import software.amazon.awssdk.http.SdkHttpResponse;

class DataKeyUnwrapperTest {
    private static final String TEST_KMS_KEY_ARN = "arn:aws:kms:us-west-2:111122223333:key/test-key";
    private final ObjectMapper json = new ObjectMapper();

    private static byte[] filledKey(byte value, int length) {
        byte[] out = new byte[length];
        Arrays.fill(out, value);
        return out;
    }

    private final class CapturingSdkHttpClient implements SdkHttpClient {
        final AtomicReference<SdkHttpRequest> lastRequest = new AtomicReference<>();
        final AtomicReference<JsonNode> lastBody = new AtomicReference<>();
        final AtomicBoolean closed = new AtomicBoolean();
        volatile int responseStatus = 200;
        volatile byte[] responsePlaintext = filledKey((byte) 0x42, 32);

        @Override
        public ExecutableHttpRequest prepareRequest(HttpExecuteRequest request) {
            return new ExecutableHttpRequest() {
                @Override
                public HttpExecuteResponse call() throws java.io.IOException {
                    lastRequest.set(request.httpRequest());
                    if (request.contentStreamProvider().isPresent()) {
                        try (InputStream in = request.contentStreamProvider().get().newStream()) {
                            lastBody.set(json.readTree(in.readAllBytes()));
                        }
                    }
                    byte[] respBytes;
                    if (responseStatus == 200) {
                        String b64 = Base64.getEncoder().encodeToString(responsePlaintext);
                        respBytes = ("{\"KeyId\":\"" + TEST_KMS_KEY_ARN + "\",\"Plaintext\":\"" + b64 + "\"}")
                                .getBytes(StandardCharsets.UTF_8);
                    } else {
                        respBytes =
                                "{\"__type\":\"InvalidCiphertextException\",\"message\":\"KMS rejected ciphertext\"}"
                                        .getBytes(StandardCharsets.UTF_8);
                    }
                    SdkHttpResponse httpResponse = SdkHttpResponse.builder()
                            .statusCode(responseStatus)
                            .putHeader("Content-Type", "application/x-amz-json-1.1")
                            .build();
                    return HttpExecuteResponse.builder()
                            .response(httpResponse)
                            .responseBody(AbortableInputStream.create(new ByteArrayInputStream(respBytes)))
                            .build();
                }

                @Override
                public void abort() {}
            };
        }

        @Override
        public void close() {
            closed.set(true);
        }
    }

    @Test
    void awsKmsUnwrapperSendsPinnedKeyIdAndExactEncryptionContextOverConfiguredEndpointAndRegion() {
        CapturingSdkHttpClient transport = new CapturingSdkHttpClient();
        Map<String, String> env = Map.of(
                "AWS_ENDPOINT_URL", "https://kms.local.example.test:8443",
                "AWS_REGION", "eu-central-1",
                "AWS_ACCESS_KEY_ID", "test-access-key",
                "AWS_SECRET_ACCESS_KEY", "test-secret-key");

        byte[] wrappedBlob = "secret-wrapped-dek-blob".getBytes(StandardCharsets.UTF_8);
        try (DataKeyUnwrapper unwrapper = DataKeyUnwrapper.awsKms(env::get, TEST_KMS_KEY_ARN, transport)) {
            byte[] unwrapped = unwrapper.unwrap(42, wrappedBlob);
            assertThat(unwrapped).isEqualTo(filledKey((byte) 0x42, 32));
        }

        SdkHttpRequest req = transport.lastRequest.get();
        assertThat(req.getUri().toString()).startsWith("https://kms.local.example.test:8443");
        assertThat(req.firstMatchingHeader("X-Amz-Target")).hasValue("TrentService.Decrypt");
        assertThat(req.firstMatchingHeader("Authorization").orElse(""))
                .contains("/eu-central-1/kms/aws4_request");

        JsonNode body = transport.lastBody.get();
        assertThat(body.path("KeyId").asText()).isEqualTo(TEST_KMS_KEY_ARN);
        assertThat(Base64.getDecoder().decode(body.path("CiphertextBlob").asText())).isEqualTo(wrappedBlob);
        assertThat(body.path("EncryptionContext").path("multica:purpose").asText()).isEqualTo("data-encryption-key");
        assertThat(body.path("EncryptionContext").path("multica:key_id").asText()).isEqualTo("42");
    }

    @Test
    void awsKmsUnwrapperSupportsS3RegionAndArnRegionFallbacksAndRejectsBadPlaintextSizeOrKmsErrors() {
        CapturingSdkHttpClient transport = new CapturingSdkHttpClient();
        Map<String, String> envWithS3Region = Map.of(
                "S3_REGION", "ap-northeast-1",
                "AWS_ACCESS_KEY_ID", "test-access-key",
                "AWS_SECRET_ACCESS_KEY", "test-secret-key");

        try (DataKeyUnwrapper unwrapper =
                DataKeyUnwrapper.awsKms(envWithS3Region::get, "alias/multica-data-key", transport)) {
            byte[] unwrapped = unwrapper.unwrap(7, "wrapped-7".getBytes(StandardCharsets.UTF_8));
            assertThat(unwrapped).hasSize(32);
            assertThat(transport.lastRequest.get().getUri().getHost())
                    .isEqualTo("kms.ap-northeast-1.amazonaws.com");
            assertThat(transport.lastRequest.get().firstMatchingHeader("Authorization").orElse(""))
                    .contains("/ap-northeast-1/kms/aws4_request");

            // Empty wrapped key is rejected before hitting KMS.
            assertThatThrownBy(() -> unwrapper.unwrap(7, new byte[0]))
                    .isInstanceOf(DataKeyException.class)
                    .hasMessageContaining("has no wrapped key");

            // Wrong plaintext key size (16 bytes instead of 32 bytes) is rejected.
            transport.responsePlaintext = filledKey((byte) 0x11, 16);
            assertThatThrownBy(() -> unwrapper.unwrap(7, "wrapped-7".getBytes(StandardCharsets.UTF_8)))
                    .isInstanceOf(DataKeyException.class)
                    .hasMessageContaining("must be 32 bytes, got 16");

            // KMS failure does not leak wrapped key bytes.
            transport.responseStatus = 400;
            assertThatThrownBy(() -> unwrapper.unwrap(7, "sensitive-wrapped-material".getBytes(StandardCharsets.UTF_8)))
                    .isInstanceOf(DataKeyException.class)
                    .satisfies(err -> assertThat(err.getMessage()).doesNotContain("sensitive-wrapped-material"));
        }

        // When neither AWS_REGION nor S3_REGION is set, falls back to the region in the KMS key ARN.
        CapturingSdkHttpClient arnTransport = new CapturingSdkHttpClient();
        Map<String, String> credsOnly = Map.of(
                "AWS_ACCESS_KEY_ID", "test-access-key",
                "AWS_SECRET_ACCESS_KEY", "test-secret-key");
        try (DataKeyUnwrapper arnUnwrapper =
                DataKeyUnwrapper.awsKms(credsOnly::get, TEST_KMS_KEY_ARN, arnTransport)) {
            assertThat(arnUnwrapper.unwrap(1, "wrapped-1".getBytes(StandardCharsets.UTF_8))).hasSize(32);
            assertThat(arnTransport.lastRequest.get().getUri().getHost())
                    .isEqualTo("kms.us-west-2.amazonaws.com");
        }
    }
}
