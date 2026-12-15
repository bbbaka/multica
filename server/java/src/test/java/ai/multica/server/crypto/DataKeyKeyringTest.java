package ai.multica.server.crypto;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DataKeyKeyringTest {
    private static final byte[] TEST_AAD = "table.column\0owner".getBytes(StandardCharsets.UTF_8);

    private static byte[] testKey(int fill) {
        byte[] key = new byte[32];
        Arrays.fill(key, (byte) fill);
        return key;
    }

    @Test
    void sealAndOpenMatchExactGoV1BinaryLayout() throws Exception {
        DataKeyKeyring keyring = DataKeyKeyring.ofStatic(Map.of(70_000, testKey(1)));
        byte[] plaintext = "{\"OPENAI_API_KEY\":\"value\"}".getBytes(StandardCharsets.UTF_8);

        byte[] sealed = keyring.seal(plaintext, TEST_AAD);

        // Exact length: 1B version + 4B big-endian keyId + 12B nonce + plaintext.length + 16B GCM tag.
        assertThat(sealed).hasSize(DataKeyKeyring.MIN_SEALED_SIZE + plaintext.length);
        assertThat(sealed[0]).isEqualTo((byte) 0x01);
        assertThat(Arrays.copyOfRange(sealed, 1, 5))
                .containsExactly((byte) 0x00, (byte) 0x01, (byte) 0x11, (byte) 0x70);
        assertThat(DataKeyKeyring.keyIdOf(sealed)).hasValue(70_000);
        assertThat(new String(sealed, StandardCharsets.ISO_8859_1)).doesNotContain("value");

        // Verify independent raw JCA AES-256-GCM decryption using Go's exact AAD = header(5B) || aadSuffix.
        byte[] header = Arrays.copyOfRange(sealed, 0, 5);
        byte[] expectedFullAad = new byte[header.length + TEST_AAD.length];
        System.arraycopy(header, 0, expectedFullAad, 0, header.length);
        System.arraycopy(TEST_AAD, 0, expectedFullAad, header.length, TEST_AAD.length);

        Cipher jca = Cipher.getInstance("AES/GCM/NoPadding");
        jca.init(Cipher.DECRYPT_MODE, new SecretKeySpec(testKey(1), "AES"), new GCMParameterSpec(128, sealed, 5, 12));
        jca.updateAAD(expectedFullAad);
        byte[] manualPlain = jca.doFinal(sealed, 17, sealed.length - 17);
        assertThat(manualPlain).isEqualTo(plaintext);

        // Verify opening via DataKeyKeyring.
        assertThat(keyring.open(sealed, TEST_AAD)).isEqualTo(plaintext);

        // Verify a raw Go-constructed V1 packet with deterministic nonce opens in Java.
        byte[] fixedNonce = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};
        Cipher enc = Cipher.getInstance("AES/GCM/NoPadding");
        enc.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(testKey(1), "AES"), new GCMParameterSpec(128, fixedNonce));
        enc.updateAAD(expectedFullAad);
        byte[] body = enc.doFinal(plaintext);
        ByteBuffer rawGoPacket = ByteBuffer.allocate(5 + 12 + body.length).order(ByteOrder.BIG_ENDIAN);
        rawGoPacket.put((byte) 0x01).putInt(70_000).put(fixedNonce).put(body);
        assertThat(keyring.open(rawGoPacket.array(), TEST_AAD)).isEqualTo(plaintext);

        // Empty plaintext produces exact 33-byte V1 ciphertext and round-trips.
        byte[] emptySealed = keyring.seal(new byte[0], TEST_AAD);
        assertThat(emptySealed).hasSize(33);
        assertThat(keyring.open(emptySealed, TEST_AAD)).isEmpty();

        // Nonce randomness: sealing identical plaintext twice produces distinct ciphertexts.
        byte[] sealedAgain = keyring.seal(plaintext, TEST_AAD);
        assertThat(sealedAgain).isNotEqualTo(sealed);
    }

    @Test
    void openDistinguishesMalformedDecryptAndUnknownKeyWithoutLeakingSecrets() {
        DataKeyKeyring key1Only = DataKeyKeyring.ofStatic(Map.of(1, testKey(1)));
        DataKeyKeyring sameKeyUnderTwoIds = DataKeyKeyring.ofStatic(Map.of(1, testKey(1), 2, testKey(1)));
        byte[] secret = "super-secret-credential".getBytes(StandardCharsets.UTF_8);
        byte[] sealed = key1Only.seal(secret, TEST_AAD);

        // Wrong AAD -> DecryptException with no cause and no secret leakage.
        assertThatThrownBy(() -> sameKeyUnderTwoIds.open(sealed, "other".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(DecryptException.class)
                .satisfies(err -> {
                    assertThat(((DataKeyException) err).isRetryable()).isFalse();
                    assertThat(err.getMessage()).doesNotContain("super-secret");
                    assertThat(err.getCause()).isNull();
                });

        // Rewriting key_id from 1 to 2 fails GCM authentication even when key 1 and key 2 share the same key bytes.
        byte[] rewrittenKeyId = sealed.clone();
        rewrittenKeyId[4] = 2;
        assertThatThrownBy(() -> sameKeyUnderTwoIds.open(rewrittenKeyId, TEST_AAD))
                .isInstanceOf(DecryptException.class);

        // Tampered tag byte -> DecryptException.
        byte[] tampered = sealed.clone();
        tampered[tampered.length - 1] ^= 0x01;
        assertThatThrownBy(() -> sameKeyUnderTwoIds.open(tampered, TEST_AAD))
                .isInstanceOf(DecryptException.class);

        // Malformed inputs: null, < 33 bytes, bad format version, key_id == 0, negative key_id.
        assertThatThrownBy(() -> sameKeyUnderTwoIds.open(null, TEST_AAD)).isInstanceOf(MalformedException.class);
        assertThatThrownBy(() -> sameKeyUnderTwoIds.open(new byte[32], TEST_AAD)).isInstanceOf(MalformedException.class);
        assertThatThrownBy(() -> sameKeyUnderTwoIds.open(new byte[] {9, 0, 0, 0, 1, 2}, TEST_AAD))
                .isInstanceOf(MalformedException.class);

        byte[] badVersion = sealed.clone();
        badVersion[0] = 0x02;
        assertThatThrownBy(() -> sameKeyUnderTwoIds.open(badVersion, TEST_AAD)).isInstanceOf(MalformedException.class);

        byte[] zeroKeyId = sealed.clone();
        Arrays.fill(zeroKeyId, 1, 5, (byte) 0);
        assertThatThrownBy(() -> sameKeyUnderTwoIds.open(zeroKeyId, TEST_AAD)).isInstanceOf(MalformedException.class);
        assertThat(DataKeyKeyring.keyIdOf(zeroKeyId)).isEmpty();

        byte[] negativeKeyId = sealed.clone();
        negativeKeyId[1] = (byte) 0x80;
        assertThatThrownBy(() -> sameKeyUnderTwoIds.open(negativeKeyId, TEST_AAD)).isInstanceOf(MalformedException.class);

        // Key ID 1 not in table when table only has key 3 -> permanent UnknownKeyException.
        DataKeyKeyring onlyKey3 = DataKeyKeyring.ofStatic(Map.of(3, testKey(1)));
        assertThatThrownBy(() -> onlyKey3.open(sealed, TEST_AAD))
                .isInstanceOf(UnknownKeyException.class)
                .satisfies(err -> assertThat(((DataKeyException) err).isRetryable()).isFalse());
    }

    @Test
    void rotationSealsWithNewestAndKeepsOlderKeysAndSupportsPinned() {
        byte[] oldSealed = DataKeyKeyring.ofStatic(Map.of(1, testKey(1)))
                .seal("old".getBytes(StandardCharsets.UTF_8), TEST_AAD);

        DataKeyKeyring rotated = DataKeyKeyring.ofStatic(Map.of(1, testKey(1), 2, testKey(2)));
        assertThat(rotated.latestKeyId()).isEqualTo(2);
        assertThat(rotated.keyCount()).isEqualTo(2);
        assertThat(new String(rotated.open(oldSealed, TEST_AAD), StandardCharsets.UTF_8)).isEqualTo("old");

        byte[] freshSealed = rotated.seal("new".getBytes(StandardCharsets.UTF_8), TEST_AAD);
        assertThat(DataKeyKeyring.keyIdOf(freshSealed)).hasValue(2);

        DataKeyKeyring pinnedTo1 = rotated.pinned(1);
        byte[] pinnedSealed = pinnedTo1.seal("pinned".getBytes(StandardCharsets.UTF_8), TEST_AAD);
        assertThat(DataKeyKeyring.keyIdOf(pinnedSealed)).hasValue(1);
        assertThat(new String(rotated.open(pinnedSealed, TEST_AAD), StandardCharsets.UTF_8)).isEqualTo("pinned");

        assertThatThrownBy(() -> rotated.pinned(3)).isInstanceOf(KeyUnavailableException.class);
    }

    @Test
    void parseReloadIntervalEnforcesOneHourDefaultAndOneMinuteMinimum() {
        assertThat(DataKeyKeyring.parseReloadInterval(null)).isEqualTo(Duration.ofHours(1));
        assertThat(DataKeyKeyring.parseReloadInterval("   ")).isEqualTo(Duration.ofHours(1));
        assertThat(DataKeyKeyring.parseReloadInterval("1m")).isEqualTo(Duration.ofMinutes(1));
        assertThat(DataKeyKeyring.parseReloadInterval("+5m")).isEqualTo(Duration.ofMinutes(5));
        assertThat(DataKeyKeyring.parseReloadInterval("90s")).isEqualTo(Duration.ofSeconds(90));
        assertThat(DataKeyKeyring.parseReloadInterval("1h30m")).isEqualTo(Duration.ofMinutes(90));
    }

    @ParameterizedTest
    @ValueSource(strings = {"0s", "5s", "59s", "59999ms", "-1m", "-1h", "hourly", "1d", "invalid"})
    void parseReloadIntervalRejectsSubMinuteOrMalformedValues(String raw) {
        assertThatThrownBy(() -> DataKeyKeyring.parseReloadInterval(raw))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("datakey: MULTICA_DATA_KEY_RELOAD_INTERVAL must be a duration of at least 1m");
    }

    private static final class FakeStore implements DataKeyKeyring.KeyStore {
        private final List<DataKeyKeyring.KeyRow> rows = new ArrayList<>();
        private final AtomicInteger reads = new AtomicInteger();
        private volatile RuntimeException error;
        private volatile long delayMillis;

        synchronized void add(int id) {
            rows.add(new DataKeyKeyring.KeyRow(
                    id, ("wrapped-" + id).getBytes(StandardCharsets.UTF_8)));
        }

        synchronized void removeFirst() {
            if (!rows.isEmpty()) {
                rows.remove(0);
            }
        }

        int readCount() {
            return reads.get();
        }

        @Override
        public List<DataKeyKeyring.KeyRow> listDataEncryptionKeys() {
            if (delayMillis > 0) {
                try {
                    Thread.sleep(delayMillis);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            reads.incrementAndGet();
            RuntimeException err = error;
            if (err != null) {
                throw err;
            }
            synchronized (this) {
                return List.copyOf(rows);
            }
        }
    }

    private static final class FakeUnwrapper implements DataKeyUnwrapper {
        private final AtomicInteger calls = new AtomicInteger();
        private volatile Set<Integer> failingIds = Set.of();

        int callCount() {
            return calls.get();
        }

        @Override
        public byte[] unwrap(int keyId, byte[] wrappedKey) {
            calls.incrementAndGet();
            String expected = "wrapped-" + keyId;
            if (failingIds.contains(keyId)
                    || !expected.equals(new String(wrappedKey, StandardCharsets.UTF_8))) {
                throw new DataKeyException("InvalidCiphertextException");
            }
            return testKey(keyId);
        }
    }

    @Test
    void reloadSkipsBrokenKeysReusesLoadedKeysAndPreservesMissingRows() {
        FakeStore store = new FakeStore();
        FakeUnwrapper kms = new FakeUnwrapper();
        kms.failingIds = Set.of(2);
        store.add(1);

        try (DataKeyKeyring keyring = DataKeyKeyring.load(store, kms, Duration.ofHours(1), false)) {
            assertThat(keyring.latestKeyId()).isEqualTo(1);

            // Key 2 fails KMS unwrap: key 1 continues sealing, while opening key 2 reports retryable KeyUnavailableException.
            store.add(2);
            keyring.reload();
            assertThat(keyring.latestKeyId()).isEqualTo(1);
            assertThat(keyring.newestKeyId()).isEqualTo(2);
            assertThat(keyring.nextPollDelay(null)).isEqualTo(Duration.ofMinutes(1));

            byte[] sealedWith1 = keyring.seal("v1".getBytes(StandardCharsets.UTF_8), TEST_AAD);
            assertThat(DataKeyKeyring.keyIdOf(sealedWith1)).hasValue(1);

            byte[] sealedWith2 = DataKeyKeyring.ofStatic(Map.of(2, testKey(2)))
                    .seal("v2".getBytes(StandardCharsets.UTF_8), TEST_AAD);
            assertThatThrownBy(() -> keyring.open(sealedWith2, TEST_AAD))
                    .isInstanceOf(KeyUnavailableException.class)
                    .satisfies(err -> assertThat(((DataKeyException) err).isRetryable()).isTrue());

            // Adding key 3: reload reuses key 1 in memory (no KMS call for 1), only calls KMS for 2 and 3.
            store.add(3);
            int kmsCallsBefore = kms.callCount();
            keyring.reload();
            assertThat(keyring.latestKeyId()).isEqualTo(3);
            assertThat(keyring.keyCount()).isEqualTo(2);
            assertThat(kms.callCount() - kmsCallsBefore).isEqualTo(2);

            // Append-only safety: if row 1 disappears from a later table read, key 1 stays in memory.
            store.removeFirst();
            keyring.reload();
            assertThat(new String(keyring.open(sealedWith1, TEST_AAD), StandardCharsets.UTF_8)).isEqualTo("v1");
        }
    }

    @Test
    void strictStartupRefusesWhenTableHasKeysAndZeroUnwrap() {
        FakeStore store = new FakeStore();
        store.add(1);
        FakeUnwrapper kms = new FakeUnwrapper();
        kms.failingIds = Set.of(1);

        assertThatThrownBy(() -> DataKeyKeyring.load(store, kms, Duration.ofHours(1), false))
                .isInstanceOf(DataKeyException.class)
                .satisfies(err -> assertThat(err.getMessage()).doesNotContain("wrapped-1"));
    }

    @Test
    void missReloadIsRateLimitedToTenSecondsAndDeduplicatesConcurrentMisses() throws Exception {
        FakeStore store = new FakeStore();
        FakeUnwrapper kms = new FakeUnwrapper();
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-14T12:00:00Z"));
        store.add(1);

        try (DataKeyKeyring keyring = new DataKeyKeyring(
                store,
                kms,
                Duration.ofHours(1),
                Duration.ofMinutes(1),
                Duration.ofSeconds(10),
                now::get,
                false)) {
            assertThat(keyring.latestKeyId()).isEqualTo(1);

            // Another replica adds key 2 and seals a value.
            store.add(2);
            byte[] sealedWith2 = DataKeyKeyring.ofStatic(Map.of(2, testKey(2)))
                    .seal("from-replica-2".getBytes(StandardCharsets.UTF_8), TEST_AAD);

            // 300 concurrent opens on unloaded key 2 must trigger exactly 1 DB read and 1 KMS call.
            store.delayMillis = 20;
            int readsBefore = store.readCount();
            int kmsBefore = kms.callCount();

            int readers = 300;
            CountDownLatch ready = new CountDownLatch(readers);
            CountDownLatch start = new CountDownLatch(1);
            try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<String>> futures = new ArrayList<>(readers);
                for (int i = 0; i < readers; i++) {
                    futures.add(pool.submit(() -> {
                        ready.countDown();
                        start.await();
                        return new String(keyring.open(sealedWith2, TEST_AAD), StandardCharsets.UTF_8);
                    }));
                }
                ready.await(5, TimeUnit.SECONDS);
                start.countDown();
                for (Future<String> future : futures) {
                    assertThat(future.get(5, TimeUnit.SECONDS)).isEqualTo("from-replica-2");
                }
            }
            assertThat(store.readCount() - readsBefore).isEqualTo(1);
            assertThat(kms.callCount() - kmsBefore).isEqualTo(1);
            store.delayMillis = 0;

            // Within 10 seconds (t + 5s), a burst of misses for future key 9 must NOT reload again.
            now.set(now.get().plusSeconds(5));
            byte[] futureKey9 = DataKeyKeyring.ofStatic(Map.of(9, testKey(9)))
                    .seal("future".getBytes(StandardCharsets.UTF_8), TEST_AAD);
            int readsDuringCooldown = store.readCount();
            for (int i = 0; i < 5; i++) {
                assertThatThrownBy(() -> keyring.open(futureKey9, TEST_AAD))
                        .isInstanceOf(KeyUnavailableException.class);
            }
            assertThat(store.readCount() - readsDuringCooldown).isZero();

            // After 10 seconds (t + 10s), reloadForMiss fires again and picks up newly added key 9.
            store.add(9);
            now.set(now.get().plusSeconds(5));
            assertThat(new String(keyring.open(futureKey9, TEST_AAD), StandardCharsets.UTF_8)).isEqualTo("future");
            assertThat(store.readCount() - readsDuringCooldown).isEqualTo(1);
        }
    }

    @Test
    void backgroundPollerRetriesFailedKeySoonAndRecovers() throws Exception {
        FakeStore store = new FakeStore();
        FakeUnwrapper kms = new FakeUnwrapper();
        kms.failingIds = Set.of(2);
        store.add(1);
        store.add(2);

        try (DataKeyKeyring keyring = new DataKeyKeyring(
                store,
                kms,
                Duration.ofMillis(40),
                Duration.ofMillis(15),
                Duration.ofSeconds(10),
                Instant::now,
                true)) {
            keyring.reload();
            assertThat(keyring.latestKeyId()).isEqualTo(1);

            // KMS recovers for key 2; background poller should load it within moments.
            kms.failingIds = Set.of();
            long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            while (keyring.latestKeyId() != 2 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat(keyring.latestKeyId()).isEqualTo(2);
        }
    }
}
