package ai.multica.server.ops;

import java.util.Arrays;
import java.util.Locale;
import org.springframework.context.ApplicationEventPublisher;

/** Server-side events go only to the private Prometheus listener. */
public enum BusinessEvent {
    SIGNUP(BusinessLabel.SIGNUP_SOURCE),
    WORKSPACE_CREATED(BusinessLabel.SOURCE),
    TEAM_INVITE_SENT,
    TEAM_INVITE_ACCEPTED,
    ONBOARDING_STARTED(BusinessLabel.PLATFORM),
    ONBOARDING_QUESTIONNAIRE_SUBMITTED,
    ONBOARDING_SOURCE_SUBMITTED,
    ONBOARDING_COMPLETED(BusinessLabel.PATH),
    CLOUD_WAITLIST_JOINED,
    ISSUE_CREATED(BusinessLabel.SOURCE, BusinessLabel.PLATFORM),
    CHAT_MESSAGE_SENT(BusinessLabel.PLATFORM),
    AGENT_CREATED(BusinessLabel.RUNTIME_MODE, BusinessLabel.SOURCE),
    SQUAD_CREATED,
    AUTOPILOT_CREATED(BusinessLabel.CADENCE),
    ISSUE_EXECUTED(BusinessLabel.SOURCE),
    RUNTIME_REGISTERED(BusinessLabel.RUNTIME_MODE, BusinessLabel.PROVIDER),
    RUNTIME_READY(BusinessLabel.RUNTIME_MODE, BusinessLabel.PROVIDER),
    RUNTIME_FAILED(BusinessLabel.RUNTIME_MODE, BusinessLabel.PROVIDER, BusinessLabel.FAILURE, BusinessLabel.RECOVERABLE),
    RUNTIME_OFFLINE(BusinessLabel.RUNTIME_MODE, BusinessLabel.PROVIDER),
    DAEMON_WS_MESSAGE_RECEIVED(BusinessLabel.KIND),
    AUTOPILOT_RUN_STARTED(BusinessLabel.CADENCE, BusinessLabel.TRIGGER_KIND),
    AUTOPILOT_RUN_TERMINAL(BusinessLabel.CADENCE, BusinessLabel.TRIGGER_KIND, BusinessLabel.STATUS),
    WEBHOOK_DELIVERY(BusinessLabel.WEBHOOK_PROVIDER, BusinessLabel.DELIVERY),
    WEBHOOK_RATE_LIMITED(BusinessLabel.WEBHOOK_GATE),
    EMAIL_RATE_LIMITED(BusinessLabel.EMAIL_ACTION, BusinessLabel.EMAIL_GATE),
    CLOUDRUNTIME_REQUEST(BusinessLabel.CLOUD_OP, BusinessLabel.CLOUD_STATUS),
    FEEDBACK_SUBMITTED(BusinessLabel.FEEDBACK, BusinessLabel.PLATFORM),
    CONTACT_SALES_SUBMITTED(BusinessLabel.CONTACT_SOURCE),
    CHAT_OUTPUT_LOCAL_PATH(BusinessLabel.LOCAL_PATH);

    record Sample(BusinessEvent event, double seconds, String[] labels) {}

    private final BusinessLabel[] labels;

    BusinessEvent(BusinessLabel... labels) {
        this.labels = labels;
    }

    String metricName() {
        return "multica_" + name().toLowerCase(Locale.ROOT) + "_total";
    }

    String[] keys() {
        return Arrays.stream(labels).map(label -> label.key).toArray(String[]::new);
    }

    public void record(ApplicationEventPublisher publisher, String... values) {
        observe(publisher, -1, values);
    }

    public void observe(ApplicationEventPublisher publisher, double seconds, String... values) {
        publisher.publishEvent(sample(seconds, values));
    }

    Sample sample(double seconds, String... values) {
        if (values.length != labels.length) throw new IllegalArgumentException("Wrong label count for " + name());
        var normalized = new String[labels.length];
        for (int i = 0; i < labels.length; i++) normalized[i] = labels[i].normalize(values[i]);
        return new Sample(this, seconds, normalized);
    }
}
