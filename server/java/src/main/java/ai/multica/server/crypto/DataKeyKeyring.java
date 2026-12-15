package ai.multica.server.crypto;

import ai.multica.server.GoDuration;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * Holds unwrapped 256-bit data encryption keys in memory, seals new values with the highest loaded key ID,
 * and opens values using the key ID recorded in the 5-byte V1 header.
 *
 * <p>Binary format (V1):
 * {@code 0x01 (1B) || key_id_be32 (4B) || nonce (12B) || AES-256-GCM(plaintext, header || aadSuffix) || tag (16B)}.
 */
public final class DataKeyKeyring implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(DataKeyKeyring.class);

    public static final byte FORMAT_V1 = 0x01;
    public static final int HEADER_SIZE = 5;
    public static final int NONCE_SIZE = 12;
    public static final int TAG_SIZE = 16;
    public static final int KEY_SIZE = 32;
    public static final int MIN_SEALED_SIZE = HEADER_SIZE + NONCE_SIZE + TAG_SIZE;

    public static final String ENV_KMS_KEY_ID = DataKeyUnwrapper.ENV_KMS_KEY_ID;
    public static final String ENV_RELOAD_INTERVAL = "MULTICA_DATA_KEY_RELOAD_INTERVAL";

    public static final Duration DEFAULT_RELOAD_INTERVAL = Duration.ofHours(1);
    public static final Duration MIN_RELOAD_INTERVAL = Duration.ofMinutes(1);
    public static final Duration MISS_RELOAD_INTERVAL = Duration.ofSeconds(10);
    public static final Duration RETRY_INTERVAL = Duration.ofMinutes(1);

    private static final String LIST_KEYS_SQL =
            "SELECT id, wrapped_key FROM data_encryption_key ORDER BY id";
    private static final byte[] EMPTY_BYTES = new byte[0];
    private static final int GCM_TAG_BITS = TAG_SIZE * 8;
    private static final SecureRandom RANDOM = new SecureRandom();

    /**
     * One row from {@code data_encryption_key}.
     */
    public record KeyRow(int id, byte[] wrappedKey) {}

    /**
     * Source of wrapped data keys from persistent storage.
     */
    @FunctionalInterface
    public interface KeyStore {
        List<KeyRow> listDataEncryptionKeys();
    }

    private record KeySet(Map<Integer, SecretKeySpec> keys, int latest, Set<Integer> listed, int newest) {
        static final KeySet EMPTY = new KeySet(Map.of(), 0, Set.of(), 0);
    }

    private final AtomicReference<KeySet> state = new AtomicReference<>(KeySet.EMPTY);
    private final KeyStore store;
    private final DataKeyUnwrapper unwrapper;
    private final Duration reloadInterval;
    private final Duration retryInterval;
    private final Duration missReloadInterval;
    private final Supplier<Instant> clock;
    private final ReentrantLock reloadLock = new ReentrantLock();
    private final ScheduledExecutorService poller;

    private volatile boolean initialLoadDone;
    private volatile boolean closed;
    private Instant lastMissReload;

    private DataKeyKeyring(KeySet staticKeys) {
        this.state.set(staticKeys);
        this.store = null;
        this.unwrapper = null;
        this.reloadInterval = DEFAULT_RELOAD_INTERVAL;
        this.retryInterval = RETRY_INTERVAL;
        this.missReloadInterval = MISS_RELOAD_INTERVAL;
        this.clock = Instant::now;
        this.poller = null;
        this.initialLoadDone = true;
    }

    /**
     * Creates a database-backed keyring using {@link JdbcClient} and starts periodic background reload.
     * The initial database query runs lazily on first key access or via {@link #validateStartupState()}.
     */
    public DataKeyKeyring(JdbcClient jdbc, DataKeyUnwrapper unwrapper, Duration reloadInterval) {
        this(jdbcKeyStore(jdbc), unwrapper, reloadInterval, RETRY_INTERVAL, MISS_RELOAD_INTERVAL, Instant::now, true);
    }

    /**
     * Creates a configurable keyring backed by {@link KeyStore} and {@link DataKeyUnwrapper}.
     */
    public DataKeyKeyring(
            KeyStore store,
            DataKeyUnwrapper unwrapper,
            Duration reloadInterval,
            Duration retryInterval,
            Duration missReloadInterval,
            Supplier<Instant> clock,
            boolean startBackgroundPoller) {
        this.store = Objects.requireNonNull(store, "store");
        this.unwrapper = Objects.requireNonNull(unwrapper, "unwrapper");
        this.reloadInterval = Objects.requireNonNull(reloadInterval, "reloadInterval");
        this.retryInterval = Objects.requireNonNull(retryInterval, "retryInterval");
        this.missReloadInterval = Objects.requireNonNull(missReloadInterval, "missReloadInterval");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.initialLoadDone = false;
        if (startBackgroundPoller) {
            this.poller = Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = Thread.ofPlatform().daemon(true).name("multica-datakey-poller").unstarted(runnable);
                return thread;
            });
            scheduleNextPoll(this.reloadInterval);
        } else {
            this.poller = null;
        }
    }

    /**
     * Builds a static in-memory keyring from fixed 32-byte AES-256 keys without a key table.
     * The highest key ID seals new values.
     */
    public static DataKeyKeyring ofStatic(Map<Integer, byte[]> keys) {
        if (keys == null || keys.isEmpty()) {
            return new DataKeyKeyring(KeySet.EMPTY);
        }
        Map<Integer, SecretKeySpec> boxes = new HashMap<>(keys.size());
        Set<Integer> listed = new HashSet<>(keys.size());
        int latest = 0;
        for (var entry : keys.entrySet()) {
            Integer idObj = entry.getKey();
            if (idObj == null || idObj <= 0) {
                throw new IllegalArgumentException("datakey: key id must be positive");
            }
            int id = idObj;
            byte[] rawKey = entry.getValue();
            if (rawKey == null || rawKey.length != KEY_SIZE) {
                throw new IllegalArgumentException("datakey: key must be 32 bytes");
            }
            boxes.put(id, new SecretKeySpec(rawKey, "AES"));
            listed.add(id);
            if (id > latest) {
                latest = id;
            }
        }
        return new DataKeyKeyring(new KeySet(Map.copyOf(boxes), latest, Set.copyOf(listed), latest));
    }

    /**
     * Creates a keyring and performs strict initial key loading immediately.
     * Fails if {@code data_encryption_key} holds rows and none of them unwraps.
     */
    public static DataKeyKeyring load(
            KeyStore store, DataKeyUnwrapper unwrapper, Duration reloadInterval, boolean startBackgroundPoller) {
        DataKeyKeyring keyring = new DataKeyKeyring(
                store, unwrapper, reloadInterval, RETRY_INTERVAL, MISS_RELOAD_INTERVAL, Instant::now, false);
        keyring.validateStartupState();
        if (startBackgroundPoller) {
            DataKeyKeyring active = new DataKeyKeyring(
                    store, unwrapper, reloadInterval, RETRY_INTERVAL, MISS_RELOAD_INTERVAL, Instant::now, true);
            active.state.set(keyring.state.get());
            active.initialLoadDone = true;
            return active;
        }
        return keyring;
    }

    /**
     * Parses {@code MULTICA_DATA_KEY_RELOAD_INTERVAL} as a Go duration (default {@code 1h}, minimum {@code 1m}).
     */
    public static Duration parseReloadInterval(String raw) {
        String trimmed = raw == null ? "" : raw.strip();
        if (trimmed.isEmpty()) {
            return DEFAULT_RELOAD_INTERVAL;
        }
        if (trimmed.startsWith("-")) {
            throw invalidReloadInterval();
        }
        String unsigned = trimmed.startsWith("+") && trimmed.length() > 1 ? trimmed.substring(1) : trimmed;
        long nanos;
        try {
            nanos = GoDuration.nanos(unsigned);
        } catch (ArithmeticException e) {
            throw invalidReloadInterval();
        }
        if (nanos < MIN_RELOAD_INTERVAL.toNanos()) {
            throw invalidReloadInterval();
        }
        return Duration.ofNanos(nanos);
    }

    private static IllegalArgumentException invalidReloadInterval() {
        return new IllegalArgumentException(
                "datakey: " + ENV_RELOAD_INTERVAL + " must be a duration of at least 1m");
    }

    /**
     * Extracts the positive key ID from a V1 sealed header, or {@link OptionalInt#empty()} if invalid.
     */
    public static OptionalInt keyIdOf(byte[] sealed) {
        if (sealed == null || sealed.length < HEADER_SIZE || sealed[0] != FORMAT_V1) {
            return OptionalInt.empty();
        }
        int id = ByteBuffer.wrap(sealed, 1, 4).order(ByteOrder.BIG_ENDIAN).getInt();
        return id > 0 ? OptionalInt.of(id) : OptionalInt.empty();
    }

    /**
     * Reports whether at least one key is loaded to seal new values with.
     */
    public boolean hasKey() {
        ensureLoaded();
        return state.get().latest() != 0;
    }

    /**
     * Reports whether the key table held any key at the last read, whether or not it unwrapped.
     */
    public boolean inUse() {
        ensureLoaded();
        return state.get().newest() != 0;
    }

    /**
     * Returns the highest loaded key ID used for sealing new values, or {@code 0} when none is loaded.
     */
    public int latestKeyId() {
        ensureLoaded();
        return state.get().latest();
    }

    /**
     * Returns the highest key ID present in the key table at the last read, or {@code 0} when empty.
     */
    public int newestKeyId() {
        ensureLoaded();
        return state.get().newest();
    }

    /**
     * Returns the number of unwrapped keys currently loaded in memory.
     */
    public int keyCount() {
        ensureLoaded();
        return state.get().keys().size();
    }

    /**
     * Returns a static snapshot keyring pinned to seal only with {@code keyId} and open with currently loaded keys.
     */
    public DataKeyKeyring pinned(int keyId) {
        ensureLoaded();
        KeySet current = state.get();
        if (!current.keys().containsKey(keyId)) {
            throw new KeyUnavailableException();
        }
        return new DataKeyKeyring(new KeySet(current.keys(), keyId, current.listed(), keyId));
    }

    /**
     * Encrypts {@code plaintext} using the newest loaded key, binding {@code header || aadSuffix} into GCM AAD.
     */
    public byte[] seal(byte[] plaintext, byte[] aadSuffix) {
        ensureLoaded();
        KeySet current = state.get();
        int keyId = current.latest();
        if (keyId == 0) {
            throw new NoKeyException();
        }
        SecretKeySpec keySpec = current.keys().get(keyId);
        if (keySpec == null) {
            throw new NoKeyException();
        }

        byte[] input = plaintext == null ? EMPTY_BYTES : plaintext;
        byte[] header = new byte[HEADER_SIZE];
        header[0] = FORMAT_V1;
        ByteBuffer.wrap(header, 1, 4).order(ByteOrder.BIG_ENDIAN).putInt(keyId);

        byte[] nonce = new byte[NONCE_SIZE];
        RANDOM.nextBytes(nonce);
        byte[] fullAad = buildAad(header, aadSuffix);

        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, keySpec, new GCMParameterSpec(GCM_TAG_BITS, nonce));
            cipher.updateAAD(fullAad);
            byte[] ciphertextAndTag = cipher.doFinal(input);

            byte[] out = new byte[HEADER_SIZE + NONCE_SIZE + ciphertextAndTag.length];
            System.arraycopy(header, 0, out, 0, HEADER_SIZE);
            System.arraycopy(nonce, 0, out, HEADER_SIZE, NONCE_SIZE);
            System.arraycopy(ciphertextAndTag, 0, out, HEADER_SIZE + NONCE_SIZE, ciphertextAndTag.length);
            return out;
        } catch (GeneralSecurityException e) {
            throw new DataKeyException("datakey: AES-GCM seal failed");
        }
    }

    /**
     * Decrypts a V1 {@code sealed} value using the key named in its header and {@code header || aadSuffix} as GCM AAD.
     * Triggers at most one key-table reload per 10 seconds when an unloaded key ID is encountered.
     */
    public byte[] open(byte[] sealed, byte[] aadSuffix) {
        if (sealed == null || sealed.length < MIN_SEALED_SIZE || sealed[0] != FORMAT_V1) {
            throw new MalformedException();
        }
        int keyId = ByteBuffer.wrap(sealed, 1, 4).order(ByteOrder.BIG_ENDIAN).getInt();
        if (keyId <= 0) {
            throw new MalformedException();
        }

        ensureLoaded();
        SecretKeySpec keySpec = state.get().keys().get(keyId);
        if (keySpec == null && store != null) {
            reloadForMiss(keyId);
            keySpec = state.get().keys().get(keyId);
        }
        if (keySpec == null) {
            KeySet current = state.get();
            if (current.listed().contains(keyId) || keyId > current.newest()) {
                throw new KeyUnavailableException();
            }
            throw new UnknownKeyException();
        }

        byte[] header = Arrays.copyOfRange(sealed, 0, HEADER_SIZE);
        byte[] fullAad = buildAad(header, aadSuffix);
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            GCMParameterSpec spec = new GCMParameterSpec(GCM_TAG_BITS, sealed, HEADER_SIZE, NONCE_SIZE);
            cipher.init(Cipher.DECRYPT_MODE, keySpec, spec);
            cipher.updateAAD(fullAad);
            int bodyOffset = HEADER_SIZE + NONCE_SIZE;
            return cipher.doFinal(sealed, bodyOffset, sealed.length - bodyOffset);
        } catch (GeneralSecurityException e) {
            throw new DecryptException();
        }
    }

    /**
     * Reloads {@code data_encryption_key} immediately in non-strict mode, keeping already loaded keys.
     */
    public void reload() {
        if (store == null) {
            return;
        }
        reloadLock.lock();
        try {
            reloadLocked(false);
        } finally {
            reloadLock.unlock();
        }
    }

    /**
     * Performs strict startup key loading: fails if {@code data_encryption_key} cannot be queried
     * or if it contains rows and zero of them unwrap via KMS.
     */
    public void validateStartupState() {
        if (store == null) {
            return;
        }
        reloadLock.lock();
        try {
            reloadLocked(true);
        } finally {
            reloadLock.unlock();
        }
    }

    @Override
    public void close() {
        closed = true;
        if (poller != null) {
            poller.shutdownNow();
        }
    }

    Duration nextPollDelay(Throwable pollError) {
        KeySet current = state.get();
        if (pollError != null || current.keys().size() != current.listed().size()) {
            return retryInterval.compareTo(reloadInterval) < 0 ? retryInterval : reloadInterval;
        }
        return reloadInterval;
    }

    private void scheduleNextPoll(Duration delay) {
        if (poller == null || closed || poller.isShutdown()) {
            return;
        }
        try {
            poller.schedule(this::pollOnce, Math.max(0L, delay.toNanos()), TimeUnit.NANOSECONDS);
        } catch (RuntimeException ignored) {
            // Executor was shut down concurrently.
        }
    }

    private void pollOnce() {
        if (closed) {
            return;
        }
        Throwable error = null;
        try {
            reload();
        } catch (RuntimeException e) {
            error = e;
            LOG.error("data keys: key table reload failed; keeping the loaded keys", e);
        }
        scheduleNextPoll(nextPollDelay(error));
    }

    private void ensureLoaded() {
        if (initialLoadDone || store == null) {
            return;
        }
        reloadLock.lock();
        try {
            if (!initialLoadDone) {
                reloadLocked(false);
            }
        } finally {
            reloadLock.unlock();
        }
    }

    private void reloadForMiss(int keyId) {
        reloadLock.lock();
        try {
            if (state.get().keys().containsKey(keyId)) {
                return;
            }
            Instant now = clock.get();
            if (lastMissReload != null
                    && Duration.between(lastMissReload, now).compareTo(missReloadInterval) < 0) {
                return;
            }
            lastMissReload = now;
            reloadLocked(false);
        } catch (RuntimeException e) {
            LOG.error("data keys: key table reload after an unknown key id failed", e);
        } finally {
            reloadLock.unlock();
        }
    }

    private void reloadLocked(boolean strict) {
        List<KeyRow> rows;
        try {
            rows = store.listDataEncryptionKeys();
        } catch (RuntimeException e) {
            throw new DataKeyException("datakey: read key table failed", e);
        }

        KeySet current = state.get();
        DataKeyException firstError = null;
        Map<Integer, SecretKeySpec> nextBoxes = new HashMap<>(rows.size());
        Set<Integer> nextListed = new HashSet<>(rows.size());
        int nextLatest = 0;
        int nextNewest = 0;

        for (KeyRow row : rows) {
            if (row == null || row.id() <= 0) {
                continue;
            }
            int id = row.id();
            nextListed.add(id);
            if (id > nextNewest) {
                nextNewest = id;
            }
            SecretKeySpec keySpec = current.keys().get(id);
            if (keySpec == null) {
                try {
                    keySpec = unwrapKey(id, row.wrappedKey());
                } catch (RuntimeException e) {
                    DataKeyException wrapped = e instanceof DataKeyException dke
                            ? dke
                            : new DataKeyException("datakey: KMS Decrypt of data key " + id + " failed", e);
                    if (firstError == null) {
                        firstError = wrapped;
                    }
                    LOG.error("data keys: skipping a key that cannot be unwrapped (key_id={})", id, wrapped);
                    continue;
                }
            }
            nextBoxes.put(id, keySpec);
            if (id > nextLatest) {
                nextLatest = id;
            }
        }

        if (strict && !nextListed.isEmpty() && nextBoxes.isEmpty()) {
            throw firstError != null
                    ? firstError
                    : new DataKeyException("datakey: no keys in data_encryption_key could be unwrapped");
        }

        for (var entry : current.keys().entrySet()) {
            int id = entry.getKey();
            if (nextListed.contains(id)) {
                continue;
            }
            LOG.error("data keys: a loaded key is missing from the key table; keeping it (key_id={})", id);
            nextBoxes.put(id, entry.getValue());
            nextListed.add(id);
            nextNewest = Math.max(nextNewest, id);
            nextLatest = Math.max(nextLatest, id);
        }

        KeySet next = new KeySet(Map.copyOf(nextBoxes), nextLatest, Set.copyOf(nextListed), nextNewest);
        state.set(next);
        initialLoadDone = true;

        if (next.latest() != current.latest()
                || next.keys().size() != current.keys().size()
                || next.newest() != current.newest()) {
            LOG.info(
                    "data keys loaded: keys={}, latest_key_id={}, newest_key_id={}",
                    next.keys().size(),
                    next.latest(),
                    next.newest());
        }
        if (next.latest() < next.newest()) {
            LOG.error(
                    "data keys: the newest key is not loaded; new values are sealed with an older key until it is (newest_key_id={}, latest_key_id={})",
                    next.newest(),
                    next.latest());
        }
    }

    private SecretKeySpec unwrapKey(int id, byte[] wrappedKey) {
        if (wrappedKey == null || wrappedKey.length == 0) {
            throw new DataKeyException("datakey: data key " + id + " has no wrapped key");
        }
        byte[] plaintext = unwrapper.unwrap(id, wrappedKey);
        if (plaintext == null) {
            throw new DataKeyException("datakey: KMS Decrypt of data key " + id + " returned no plaintext");
        }
        try {
            if (plaintext.length != KEY_SIZE) {
                throw new DataKeyException(
                        "datakey: data key " + id + " must be " + KEY_SIZE + " bytes, got " + plaintext.length);
            }
            return new SecretKeySpec(plaintext, "AES");
        } finally {
            Arrays.fill(plaintext, (byte) 0);
        }
    }

    private static byte[] buildAad(byte[] header, byte[] suffix) {
        if (suffix == null || suffix.length == 0) {
            return header;
        }
        byte[] aad = new byte[header.length + suffix.length];
        System.arraycopy(header, 0, aad, 0, header.length);
        System.arraycopy(suffix, 0, aad, header.length, suffix.length);
        return aad;
    }

    private static KeyStore jdbcKeyStore(JdbcClient jdbc) {
        Objects.requireNonNull(jdbc, "jdbc");
        return () -> jdbc.sql(LIST_KEYS_SQL)
                .query((rs, rowNum) -> new KeyRow(rs.getInt("id"), rs.getBytes("wrapped_key")))
                .list();
    }
}
