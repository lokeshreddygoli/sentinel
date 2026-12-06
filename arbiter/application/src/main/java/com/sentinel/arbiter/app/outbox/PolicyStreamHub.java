package com.sentinel.arbiter.app.outbox;

import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.arbiter.policyengine.PolicySnapshotBuilder;
import com.sentinel.arbiter.rbacabac.ApiClientService;
import com.sentinel.proto.v1.PolicySnapshot;
import com.sentinel.proto.v1.StreamHeartbeat;
import com.sentinel.proto.v1.StreamPoliciesResponse;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import jakarta.annotation.PostConstruct;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * In-memory Config Distribution stream hub fed exclusively by the PostgreSQL transactional outbox.
 * Restores the monotonic sequence baseline from PostgreSQL on startup and falls back to full
 * PolicySnapshot whenever a reconnecting gateway falls outside the buffered history window.
 */
@Component
public class PolicyStreamHub {

  private static final Logger log = LoggerFactory.getLogger(PolicyStreamHub.class);
  private static final int MAX_HISTORY = 2000;

  private final PolicySnapshotBuilder snapshotBuilder;
  private final ApiClientService apiClientService;
  private final JdbcTemplate jdbc;
  private final TimeProvider clock;

  private final AtomicLong latestSequence = new AtomicLong(0);
  private final Deque<StreamPoliciesResponse> history = new ArrayDeque<>();
  private final Map<String, Subscriber> subscribers = new ConcurrentHashMap<>();

  public PolicyStreamHub(
      PolicySnapshotBuilder snapshotBuilder,
      ApiClientService apiClientService,
      JdbcTemplate jdbc,
      TimeProvider clock) {
    this.snapshotBuilder = snapshotBuilder;
    this.apiClientService = apiClientService;
    this.jdbc = jdbc;
    this.clock = clock;
  }

  @PostConstruct
  public void restoreSequenceBaseline() {
    try {
      Long maxId =
          jdbc.queryForObject(
              "SELECT COALESCE(MAX(id), 0) FROM outbox_events WHERE status = 'DISPATCHED'",
              Long.class);
      if (maxId != null && maxId > 0) {
        latestSequence.updateAndGet(cur -> Math.max(cur, maxId));
      }
    } catch (Exception ex) {
      log.warn("Could not initialize outbox sequence baseline: {}", ex.getMessage());
    }
  }

  private static final class Subscriber {
    final String key;
    final StreamObserver<StreamPoliciesResponse> observer;

    Subscriber(String key, StreamObserver<StreamPoliciesResponse> observer) {
      this.key = key;
      this.observer = observer;
    }

    synchronized boolean send(StreamPoliciesResponse msg) {
      try {
        if (observer instanceof ServerCallStreamObserver<StreamPoliciesResponse> scso
            && scso.isCancelled()) {
          return false;
        }
        observer.onNext(msg);
        return true;
      } catch (Exception ex) {
        return false;
      }
    }
  }

  public PolicySnapshot buildSnapshot() {
    long seq = latestSequence.get();
    return PolicySnapshot.newBuilder()
        .setSnapshotSequence(seq)
        .setGeneratedAt(TimeProvider.toProto(clock.now()))
        .addAllTenants(snapshotBuilder.allTenants())
        .addAllRoutes(snapshotBuilder.allEnabledRoutes())
        .addAllPolicies(snapshotBuilder.allActivePolicies())
        .addAllRevocations(apiClientService.listActiveRevocations())
        .build();
  }

  public void subscribe(
      String gatewayId,
      long nodeEpoch,
      long lastAppliedSequence,
      StreamObserver<StreamPoliciesResponse> observer) {
    String subKey = gatewayId + ":" + nodeEpoch;
    Subscriber sub = new Subscriber(subKey, observer);

    if (observer instanceof ServerCallStreamObserver<StreamPoliciesResponse> scso) {
      scso.setOnCancelHandler(() -> subscribers.remove(subKey, sub));
    }

    List<StreamPoliciesResponse> catchUp = null;
    PolicySnapshot fullSnapshot = null;

    synchronized (this) {
      long currentSeq = latestSequence.get();
      long earliestBuffered =
          history.isEmpty() ? currentSeq + 1 : history.peekFirst().getSequence();
      if (lastAppliedSequence > 0
          && lastAppliedSequence <= currentSeq
          && lastAppliedSequence >= earliestBuffered - 1) {
        catchUp = new ArrayList<>();
        for (StreamPoliciesResponse item : history) {
          if (item.getSequence() > lastAppliedSequence) {
            catchUp.add(item);
          }
        }
      } else {
        fullSnapshot = buildSnapshot();
      }
      subscribers.put(subKey, sub);
    }

    if (fullSnapshot != null) {
      StreamPoliciesResponse initial =
          StreamPoliciesResponse.newBuilder()
              .setSequence(fullSnapshot.getSnapshotSequence())
              .setEmittedAt(TimeProvider.toProto(clock.now()))
              .setFullSnapshot(fullSnapshot)
              .build();
      if (!sub.send(initial)) {
        subscribers.remove(subKey, sub);
      }
    } else if (catchUp != null) {
      for (StreamPoliciesResponse msg : catchUp) {
        if (!sub.send(msg)) {
          subscribers.remove(subKey, sub);
          return;
        }
      }
    }
  }

  public void publishDelta(long sequence, StreamPoliciesResponse.Builder builder) {
    StreamPoliciesResponse msg =
        builder.setSequence(sequence).setEmittedAt(TimeProvider.toProto(clock.now())).build();

    synchronized (this) {
      latestSequence.updateAndGet(cur -> Math.max(cur, sequence));
      history.addLast(msg);
      while (history.size() > MAX_HISTORY) {
        history.removeFirst();
      }
    }

    for (var entry : subscribers.entrySet()) {
      if (!entry.getValue().send(msg)) {
        subscribers.remove(entry.getKey(), entry.getValue());
        log.debug("Removed disconnected policy stream subscriber {}", entry.getKey());
      }
    }
  }

  @Scheduled(fixedDelayString = "${sentinel.stream.heartbeat-interval-ms:10000}")
  public void sendHeartbeats() {
    if (subscribers.isEmpty()) {
      return;
    }
    Instant now = clock.now();
    StreamPoliciesResponse hb =
        StreamPoliciesResponse.newBuilder()
            .setSequence(latestSequence.get())
            .setEmittedAt(TimeProvider.toProto(now))
            .setHeartbeat(
                StreamHeartbeat.newBuilder().setServerTime(TimeProvider.toProto(now)).build())
            .build();
    for (var entry : subscribers.entrySet()) {
      if (!entry.getValue().send(hb)) {
        subscribers.remove(entry.getKey(), entry.getValue());
      }
    }
  }

  public int subscriberCount() {
    return subscribers.size();
  }
}
