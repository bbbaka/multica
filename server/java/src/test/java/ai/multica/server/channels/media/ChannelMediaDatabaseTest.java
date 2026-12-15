package ai.multica.server.channels.media;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;

import ai.multica.server.channels.ChannelTestSchema;
import ai.multica.server.channels.media.ChannelMediaService.Media;
import ai.multica.server.storage.LocalObjectStorage;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.jdbc.JdbcConnectionDetails;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = {"DATABASE_URL=${MULTICA_TEST_DATABASE_URL}", "REDIS_URL=", "JWT_SECRET="})
@EnabledIfEnvironmentVariable(named = "MULTICA_TEST_DATABASE_URL", matches = ".+")
class ChannelMediaDatabaseTest {
    @Autowired JdbcConnectionDetails database;
    @TempDir Path files;
    private final UUID workspace = UUID.randomUUID();
    private final UUID session = UUID.randomUUID();
    private final UUID message = UUID.randomUUID();
    private final UUID sender = UUID.randomUUID();
    private final UUID installation = UUID.randomUUID();
    private static final byte[] DATA = {1, 2, 3, 4};
    private ChannelTestSchema schema;
    private JdbcTemplate db;
    private LocalObjectStorage storage;
    private ChannelMediaService media;
    private ChannelMediaReconciler reconciler;

    @BeforeEach
    void prepare() {
        schema = new ChannelTestSchema(database, "channel_media_pending_object", "chat_message", "chat_session", "attachment",
                "issue", "comment", "channel_installation", "channel_chat_session_binding");
        db = schema.db;
        storage = spy(new LocalObjectStorage(files, ""));
        media = new ChannelMediaService(schema.client, schema.transactions, storage);
        reconciler = new ChannelMediaReconciler(schema.client, storage);
        UUID agent = UUID.randomUUID();
        db.update("""
                INSERT INTO channel_installation (id, workspace_id, agent_id, installer_user_id, channel_type)
                VALUES (?, ?, ?, ?, 'telegram')
                """, installation, workspace, agent, sender);
        db.update("INSERT INTO chat_session (id, workspace_id, agent_id, creator_id) VALUES (?, ?, ?, ?)",
                session, workspace, agent, sender);
        db.update("""
                INSERT INTO channel_chat_session_binding (chat_session_id, installation_id, channel_type, channel_chat_id, chat_type)
                VALUES (?, ?, 'telegram', 'chat', 'direct')
                """, session, installation);
        db.update("""
                INSERT INTO chat_message (id, chat_session_id, role, content, channel_ingested, channel_media_pending_until)
                VALUES (?, ?, 'user', 'café [x] 🙂 [x]', true, now()+interval '45 seconds')
                """, message, session);
    }

    @AfterEach
    void cleanUp() {
        if (schema != null) schema.close();
    }

    @Test
    void bindsOnceInOriginalOrderAndOnlyInitializesTheFirstTitle() throws Exception {
        Media file = upload(1);
        Media picture = media.upload(workspace, installation, message, null, "example.png", "image/png", DATA, "[x]", 0);
        reconciler.sweep();
        var ids = bind(file, picture, file);
        assertThat(ids).hasSize(2);
        assertThat(content()).isEqualTo("café ![](/api/attachments/" + ids.get(1)
                + "/download) 🙂 [附件a\\[b\\].txt](/api/attachments/" + ids.getFirst() + "/download)");
        assertThat(db.queryForObject("SELECT title FROM chat_session", String.class)).isEqualTo("附件a[b]");
        assertThat(db.queryForList("""
                SELECT id FROM attachment WHERE chat_session_id=? AND chat_message_id=? AND uploader_id=?
                  AND workspace_id=? AND issue_id IS NULL AND uploader_type='member' AND size_bytes=4
                """, UUID.class, session, message, sender, workspace)).containsExactlyInAnyOrderElementsOf(ids);
        assertThat(bind(file, picture)).isEmpty();
        assertCleared();
        assertThat(pending()).isZero();
        assertThat(media.read(workspace, ids.getFirst(), 4)).isEqualTo(DATA);
        assertThatThrownBy(() -> media.read(workspace, ids.getFirst(), 3)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> media.read(UUID.randomUUID(), ids.getFirst())).isInstanceOf(IOException.class);
    }

    @Test
    void rejectsWrongWorkspaceInstallationNonChannelMessageAndUnsafeKeysBeforePut() {
        for (String key : List.of("workspaces/" + workspace + "/../other", "workspaces/" + workspace
                + "/telegram/" + installation + "/../x", "workspaces/" + UUID.randomUUID() + "/x")) {
            assertThatThrownBy(() -> media.upload(workspace, installation, message, key, "", "", DATA, "", 0))
                    .isInstanceOf(IOException.class);
        }
        assertThatThrownBy(() -> media.upload(workspace, UUID.randomUUID(), message, null, "", "", DATA, "", 0))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> media.upload(UUID.randomUUID(), installation, message, null, "", "", DATA, "", 0))
                .isInstanceOf(IOException.class);
        db.update("UPDATE chat_message SET channel_ingested=false");
        assertThatThrownBy(() -> upload(0)).isInstanceOf(IOException.class);
        assertThat(pending()).isZero();
        assertThat(files).isEmptyDirectory();
    }

    @Test
    void failedPutLeavesCommittedIntentAndAnEmptyResolutionReleasesDispatch() throws Exception {
        String key = "workspaces/" + workspace + "/telegram/" + installation + "/" + "a".repeat(64);
        doThrow(new IOException("upload interrupted")).when(storage).upload(key, DATA, "text/plain", "test");
        assertThatThrownBy(() -> media.upload(workspace, installation, message, key, "test", "text/plain", DATA, "", 0))
                .isInstanceOf(IOException.class);
        assertThat(pending()).isOne();
        assertThat(bind()).isEmpty();
        assertCleared();
        age();
        reconciler.sweep();
        assertThat(state()).isEqualTo("tombstoned:0");
    }

    @Test
    void aReplayCannotOverwriteAnAlreadyBoundObjectOrClearAnotherTenantBarrier() throws Exception {
        Media file = upload(0);
        assertThat(media.bind(UUID.randomUUID(), session, message, sender, null, null, null, List.of(file))).isEmpty();
        assertThat(db.queryForObject("SELECT channel_media_pending_until IS NOT NULL FROM chat_message", Boolean.class)).isTrue();
        UUID id = bind(file).getFirst();
        assertThatThrownBy(() -> media.upload(workspace, installation, message, file.key(), "test", "text/plain",
                new byte[] {8}, "", 0)).isInstanceOf(IOException.class);
        assertThat(pending()).isZero();
        assertThat(media.read(workspace, id)).isEqualTo(DATA);
    }

    @Test
    void bindingCannotTakeAnIntentFromAnotherMessageOrReplaceItsUrl() throws Exception {
        Media file = upload(0);
        db.update("UPDATE channel_media_pending_object SET chat_message_id=gen_random_uuid()");
        assertThat(bind(file)).isEmpty();
        db.update("UPDATE channel_media_pending_object SET chat_message_id=?,storage_url='other'", message);
        assertThat(bind(file)).isEmpty();
        assertThat(pending()).isOne();
        assertThat(db.queryForObject("SELECT count(*) FROM attachment", Integer.class)).isZero();
        assertThat(content()).isEqualTo("café [x] 🙂 [x]");
        assertCleared();
    }

    @Test
    void rollsBackAttachmentAndLedgerTogetherButUnblocksTheTurnAfterFailure() throws Exception {
        Media file = upload(0);
        db.execute("ALTER TABLE chat_message ADD CONSTRAINT test_content CHECK (content NOT LIKE '%/download%')");
        assertThatThrownBy(() -> bind(file)).isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
        assertThat(db.queryForObject("SELECT count(*) FROM attachment", Integer.class)).isZero();
        assertThat(db.queryForObject("SELECT state FROM channel_media_pending_object", String.class)).isEqualTo("pending");
        assertThat(db.queryForObject("SELECT title FROM chat_session", String.class)).isEmpty();
        assertCleared();
    }

    @Test
    void issueMaterializationPreservesInlineOrderMarkersAndSkipsQuotedCommands() throws Exception {
        String command = "/issue fix\nRésumé 🙂 [x]";
        UUID issue = issue("Résumé 🙂 [x]");
        db.update("UPDATE chat_message SET content=?, message_kind='channel_command'", "/issue fix\n[x]\n" + command);
        var ids = media.bind(workspace, session, message, sender, issue, "Résumé 🙂 [x]", command, List.of(upload(1), upload(0)));
        assertThat(description()).isEqualTo(block(ids.get(1)) + "\n\nRésumé 🙂 " + block(ids.getFirst()));
        assertThat(content()).isEqualTo("/issue fix\n[x]\n" + command);
        assertThat(db.queryForObject("""
                SELECT count(*) FROM attachment WHERE issue_id=? AND chat_session_id IS NULL AND chat_message_id IS NULL
                """, Integer.class, issue)).isEqualTo(2);
        assertCleared();
    }

    @Test
    void preservesAConcurrentIssueEditAndLeavesAttachmentLinkedWhenDescriptionIsFull() throws Exception {
        UUID issue = issue("new description");
        db.update("UPDATE chat_message SET content='/issue check' || chr(10) || '[x]'");
        var ids = media.bind(workspace, session, message, sender, issue, "[x]", "/issue check", List.of(upload(0)));
        assertThat(description()).isEqualTo("new description\n\n" + block(ids.getFirst()));
        db.update("UPDATE issue SET description=repeat('🙂',65536)");
        var more = media.bind(workspace, session, message, sender, issue, "[x]", "/issue check", List.of(upload(0)));
        assertThat(more).hasSize(1);
        assertThat(description()).isEqualTo("🙂".repeat(65536));
        assertThat(db.queryForObject("SELECT count(*) FROM attachment WHERE issue_id=?", Integer.class, issue)).isEqualTo(2);
    }

    @Test
    void lateUploadIsDeletedAgainAndFailedPassDoesNotResetTheSchedule() throws Exception {
        Media file = upload(0);
        age();
        reconciler.sweep();
        assertThat(state()).isEqualTo("tombstoned:0");
        assertThat(storage.listKeys("workspaces/")).isEmpty();
        storage.upload(file.key(), DATA, file.contentType(), file.filename());
        doThrow(new IOException("sensitive provider details")).doCallRealMethod().when(storage).deleteObject(file.key());
        age();
        reconciler.sweep();
        assertThat(state()).isEqualTo("tombstoned:0");
        assertThat(db.queryForObject("""
                SELECT lease_token IS NULL AND last_error IS NOT NULL AND last_error NOT LIKE '%sensitive%'
                  AND next_attempt_at > now() FROM channel_media_pending_object
                """, Boolean.class)).isTrue();
        for (int pass = 1; pass <= 3; pass++) {
            age();
            reconciler.sweep();
            assertThat(state()).isEqualTo("tombstoned:" + pass);
            assertThat(storage.listKeys("workspaces/")).isEmpty();
        }
        age();
        reconciler.sweep();
        assertThat(pending()).isZero();
    }

    @Test
    void aDurableReferenceWinsEvenOnATombstonePass() throws Exception {
        Media file = upload(0);
        db.update("UPDATE channel_media_pending_object SET state='tombstoned'");
        db.update("""
                INSERT INTO attachment (workspace_id,chat_message_id,uploader_type,uploader_id,filename,url,content_type,size_bytes)
                VALUES (?,?,'member',?,'file',?,'application/octet-stream',4)
                """, workspace, message, sender, file.url());
        age();
        reconciler.sweep();
        assertThat(storage.listKeys("workspaces/")).contains(file.key());
        assertThat(pending()).isZero();
        assertThat(reconciler.counters()).containsEntry("rows_referenced", 1L).containsEntry("tombstone_referenced", 1L);
    }

    @Test
    void deleteLeaseExcludesBindAndReuploadAndAStaleOwnerCannotSettle() throws Exception {
        Media file = upload(0);
        age();
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        doAnswer(invocation -> {
            started.countDown();
            release.await();
            return invocation.callRealMethod();
        }).when(storage).deleteObject(file.key());
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var sweep = executor.submit(() -> { reconciler.sweep(); return null; });
            try {
                assertThat(started.await(30, TimeUnit.SECONDS)).isTrue();
                assertThat(bind(file)).isEmpty();
                assertThatThrownBy(() -> media.upload(workspace, installation, message, file.key(), "a", "", DATA, "", 0))
                        .isInstanceOf(IOException.class);
                reconciler.sweep();
                assertThat(db.queryForObject("SELECT attempt FROM channel_media_pending_object", Integer.class)).isOne();
                db.update("UPDATE channel_media_pending_object SET lease_token=gen_random_uuid()");
            } finally {
                release.countDown();
            }
            sweep.get();
        }
        assertThat(state()).isEqualTo("deleting:0");
        db.update("UPDATE channel_media_pending_object SET lease_expires_at=now()-interval '1 second'");
        reconciler.sweep();
        assertThat(state()).isEqualTo("tombstoned:0");
        assertThat(reconciler.counters()).containsEntry("objects_deleted", 1L);
    }

    private void age() {
        db.update("UPDATE channel_media_pending_object SET created_at=now()-interval '1 hour',next_attempt_at=now()");
    }

    private int pending() {
        return db.queryForObject("SELECT count(*) FROM channel_media_pending_object", Integer.class);
    }

    private String state() {
        return db.queryForObject("SELECT state||':'||tombstone_pass FROM channel_media_pending_object", String.class);
    }

    private String content() {
        return db.queryForObject("SELECT content FROM chat_message", String.class);
    }

    private void assertCleared() {
        assertThat(db.queryForObject("SELECT channel_media_pending_until IS NULL FROM chat_message", Boolean.class)).isTrue();
    }

    private Media upload(int index) throws Exception {
        return media.upload(workspace, installation, message, null, "附件a[b].txt", "text/plain", DATA, "[x]", index);
    }

    private List<UUID> bind(Media... refs) {
        return media.bind(workspace, session, message, sender, null, null, null, List.of(refs));
    }

    private UUID issue(String description) {
        return db.queryForObject("""
                INSERT INTO issue (workspace_id,title,creator_type,creator_id,description) VALUES (?,'Test','member',?,?)
                RETURNING id
                """, UUID.class, workspace, sender, description);
    }

    private String description() {
        return db.queryForObject("SELECT description FROM issue", String.class);
    }

    private static String block(UUID id) {
        return "[附件a\\[b\\].txt](/api/attachments/" + id + "/download)\n\n<!-- multica:channel-media:" + id + " -->";
    }
}
