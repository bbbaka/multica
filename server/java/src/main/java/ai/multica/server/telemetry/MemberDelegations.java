package ai.multica.server.telemetry;

import ai.multica.server.reads.SqlcQueries;
import java.sql.Types;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionException;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public final class MemberDelegations {
    private static final Logger LOG = LoggerFactory.getLogger(MemberDelegations.class);
    private static final String RECORD = SqlcQueries.load("member_delegation.sql").statement("RecordMemberDelegationDay");
    private final boolean enabled;
    private final JdbcClient jdbc;
    private final TransactionTemplate transaction;

    public MemberDelegations(JdbcClient jdbc, PlatformTransactionManager manager, Environment env) {
        this.enabled = SelfHostTelemetry.enabled(env.getProperty("DO_NOT_TRACK", ""))
                && (env.getProperty("MULTICA_JAVA_PRIMARY", Boolean.class, false)
                    || env.getProperty("MULTICA_JAVA_WORKERS", Boolean.class, false));
        this.jdbc = jdbc;
        transaction = new TransactionTemplate(manager);
        // An unavailable ledger must not poison the surrounding enqueue transaction.
        transaction.setPropagationBehavior(TransactionDefinition.PROPAGATION_NESTED);
        transaction.setTimeout(2);
    }

    public void record(UUID member, Instant actedAt) {
        if (!enabled || member == null) return;
        try {
            transaction.executeWithoutResult(status -> jdbc.sql(RECORD)
                    .param("user_id", member)
                    .param("acted_at", actedAt == null ? null : actedAt.atOffset(ZoneOffset.UTC), Types.TIMESTAMP_WITH_TIMEZONE)
                    .update());
        } catch (DataAccessException | TransactionException unavailable) {
            LOG.warn("Member activity record unavailable. Continuing without telemetry.");
        }
    }
}
