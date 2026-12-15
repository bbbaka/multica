package ai.multica.server.channels.delivery;

import ai.multica.server.channels.ChannelTextSender;
import ai.multica.server.channels.ChannelTextSender.DeliveryException;
import ai.multica.server.channels.ChannelTextSender.Kind;
import ai.multica.server.channels.delivery.ChannelReplyStore.Attachment;
import ai.multica.server.channels.delivery.ChannelReplyStore.Lease;
import ai.multica.server.channels.delivery.ChannelReplyStore.Target;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** One durable delivery per original task, including automatic retry attempts on other replicas. */
final class ChannelReplyDelivery {
    private static final Set<String> WITH_FILES = Set.of("telegram", "weixin", "wecom", "feishu", "lark");
    private static final Duration BUSY = Duration.ofMillis(250);
    private static final Duration BACKOFF = Duration.ofSeconds(1);
    private final ChannelReplyStore store;
    private final ChannelTextSender sender;

    ChannelReplyDelivery(ChannelReplyStore store, ChannelTextSender sender) {
        this.store = store;
        this.sender = sender;
    }

    void partial(Target target, String text) throws InterruptedException {
        if (!"telegram".equals(target.platform()) || !"running".equals(target.status()) || text.isBlank()) return;
        Lease lease = store.acquire(target, false).orElse(null);
        if (lease == null) return;
        boolean edit = !lease.previous().isEmpty();
        try {
            if (ambiguous(lease) || lease.sent() != 0) return;
            if (edit ? !store.renew(lease) : !store.markSending(lease)) return;
            String id = call(target, chunks(text, target.platform()).getFirst(), lease.previous(), null);
            if (!edit) store.placeholder(lease, id);
        } catch (DeliveryException failed) {
            if (!edit && failed.kind() == Kind.UNKNOWN) store.unknown(lease);
            else if (!edit) store.reset(lease);
        } finally {
            store.release(lease);
        }
    }

    /**
     * A positive delay keeps this chat's later replies behind the current turn.
     * A known provider message can be edited safely. A new send with a lost response cannot be repeated.
     */
    Duration terminal(Target target) throws InterruptedException {
        if (!Set.of("completed", "failed", "cancelled").contains(target.status())) return Duration.ZERO;
        if ("wecom".equals(target.platform()) && !sender.ownsConnection(target.installation())) return BUSY;
        Lease lease = store.acquire(target, true).orElse(null);
        if (lease == null) return store.closed(target) ? Duration.ZERO : BUSY;
        boolean deferred = false;
        try {
            if (ambiguous(lease)) return settle(lease, "send_result_unknown");
            if ("cancelled".equals(target.status())) return settle(lease, "cancelled");
            boolean failed = "failed".equals(target.status());
            if (failed && Set.of("slack", "wecom").contains(target.platform())) return settle(lease, "failed");
            String content = failed ? failureNotice(target.platform()) : target.content();
            List<String> text = chunks(content, target.platform());
            List<Attachment> files = !failed && WITH_FILES.contains(target.platform())
                    ? store.attachments(target) : List.of();
            if (text.isEmpty() && files.isEmpty()) return settle(lease, "empty_reply");
            for (int index = lease.sent(); index < text.size() + files.size(); index++) {
                Attachment file = index < text.size() ? null : files.get(index - text.size());
                String previous = index == 0 && file == null ? lease.previous() : "";
                boolean edit = !previous.isEmpty();
                if (!store.renew(lease) || (!edit && !store.markSending(lease))) return BUSY;
                String id;
                try {
                    id = call(target, file == null ? text.get(index) : "", previous, file);
                } catch (DeliveryException error) {
                    if (!edit && error.kind() == Kind.UNKNOWN) {
                        store.unknown(lease);
                        return settle(lease, "send_result_unknown");
                    }
                    if (!edit) store.reset(lease);
                    if (error.kind() == Kind.REJECTED) {
                        if (file != null) {
                            if (!store.markSending(lease)) return BUSY;
                            try {
                                id = call(target, fileNotice(target.platform()), "", null);
                            } catch (DeliveryException notice) {
                                if (notice.kind() == Kind.UNKNOWN) {
                                    store.unknown(lease);
                                    return settle(lease, "send_result_unknown");
                                }
                                store.reset(lease);
                                return settle(lease, "send_failed");
                            }
                        } else {
                            return settle(lease, edit ? "edit_rejected" : "send_failed");
                        }
                    } else {
                        Duration delay = error.retryAfter().isPositive() ? error.retryAfter() : BACKOFF;
                        if (delay.compareTo(Duration.ofMinutes(5)) > 0 || !store.withinRetryBudget(lease, delay)) {
                            return settle(lease, "retry_expired");
                        }
                        deferred = store.extend(lease, delay);
                        return delay;
                    }
                }
                if (!store.record(lease, id, index + 1)) return BUSY;
            }
            return settle(lease, failed ? "failure_notice" : "delivered");
        } catch (InterruptedException | RuntimeException stopped) {
            store.interrupted(lease);
            throw stopped;
        } finally {
            if (!deferred) store.release(lease);
        }
    }

    private boolean ambiguous(Lease lease) {
        if ("in_flight".equals(lease.state())) {
            store.unknown(lease);
            return true;
        }
        return "unknown".equals(lease.state());
    }

    private Duration settle(Lease lease, String reason) {
        store.settle(lease, reason);
        return Duration.ZERO;
    }

    private String call(Target target, String text, String previous, Attachment file)
            throws DeliveryException, InterruptedException {
        var send = new FutureTask<>(() -> file == null ? sender.send(target.task(), text, previous)
                : sender.sendAttachment(target.task(), file.id(), file.filename(), file.contentType()));
        Thread.ofVirtual().name("channel-provider-send").start(send);
        try {
            String id = send.get(20, TimeUnit.SECONDS);
            if (id == null || id.isBlank()) throw new DeliveryException(Kind.UNKNOWN);
            return id;
        } catch (TimeoutException timeout) {
            throw new DeliveryException(Kind.UNKNOWN);
        } catch (ExecutionException failed) {
            if (failed.getCause() instanceof DeliveryException e) throw e;
            if (failed.getCause() instanceof Error error) throw error;
            throw new DeliveryException(Kind.UNKNOWN);
        } finally {
            send.cancel(true);
        }
    }

    private static String failureNotice(String platform) {
        return "telegram".equals(platform) ? "❌ The agent run failed. Please try again."
                : "This run failed. Open Multica to review the error and try again.";
    }

    private static String fileNotice(String platform) {
        if ("telegram".equals(platform)) {
            return "⚠️ I couldn't confirm that every file from this reply reached Telegram. "
                    + "Anything missing is still attached to the reply in Multica.";
        }
        return "This file could not be sent here. It is still attached to the reply in Multica.";
    }

    static List<String> chunks(String body, String platform) {
        if (body == null || body.isBlank()) return List.of();
        int limit = switch (platform) {
            case "telegram" -> 3500;
            case "weixin" -> 4000;
            case "wecom" -> 20480;
            case "slack" -> 40000;
            default -> 4000;
        };
        List<String> result = new ArrayList<>();
        int offset = 0;
        int used = 0;
        for (int i = 0; i < body.length();) {
            int cp = body.codePointAt(i);
            int units = switch (platform) {
                case "telegram" -> Character.charCount(cp);
                case "wecom" -> cp < 128 ? 1 : cp < 2048 ? 2 : cp < 65536 ? 3 : 4;
                default -> 1;
            };
            if (used + units > limit) {
                result.add(body.substring(offset, i));
                offset = i;
                used = 0;
            }
            used += units;
            i += Character.charCount(cp);
        }
        result.add(body.substring(offset));
        return result;
    }
}
