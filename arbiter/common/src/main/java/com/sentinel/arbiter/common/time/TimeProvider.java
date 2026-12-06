package com.sentinel.arbiter.common.time;

import com.google.protobuf.Timestamp;
import java.time.Instant;

/** Injectable clock abstraction for deterministic testing across Arbiter modules. */
@FunctionalInterface
public interface TimeProvider {
  Instant now();

  static TimeProvider systemUtc() {
    return Instant::now;
  }

  static Timestamp toProto(Instant instant) {
    if (instant == null) {
      return Timestamp.getDefaultInstance();
    }
    return Timestamp.newBuilder()
        .setSeconds(instant.getEpochSecond())
        .setNanos(instant.getNano())
        .build();
  }

  static Instant fromProto(Timestamp timestamp) {
    if (timestamp == null || (timestamp.getSeconds() == 0 && timestamp.getNanos() == 0)) {
      return Instant.EPOCH;
    }
    return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
  }
}
