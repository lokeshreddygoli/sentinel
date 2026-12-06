package com.sentinel.arbiter.common.trace;

import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** W3C Trace Context (traceparent) parser and generator for cross-plane correlation. */
public final class TraceContext {

  private static final Pattern TRACEPARENT =
      Pattern.compile("^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$");
  private static final SecureRandom RANDOM = new SecureRandom();

  private final String traceId;
  private final String spanId;
  private final String traceFlags;

  public TraceContext(String traceId, String spanId, String traceFlags) {
    this.traceId = traceId;
    this.spanId = spanId;
    this.traceFlags = traceFlags;
  }

  public static TraceContext parseOrNew(String header) {
    if (header != null) {
      Matcher matcher = TRACEPARENT.matcher(header.trim().toLowerCase());
      if (matcher.matches()) {
        String traceId = matcher.group(2);
        String spanId = matcher.group(3);
        if (!"00000000000000000000000000000000".equals(traceId)
            && !"0000000000000000".equals(spanId)) {
          return new TraceContext(traceId, spanId, matcher.group(4));
        }
      }
    }
    return new TraceContext(randomHex(16), randomHex(8), "01");
  }

  public TraceContext childSpan() {
    return new TraceContext(traceId, randomHex(8), traceFlags);
  }

  public String toTraceparent() {
    return "00-" + traceId + "-" + spanId + "-" + traceFlags;
  }

  public String traceId() {
    return traceId;
  }

  public String spanId() {
    return spanId;
  }

  private static String randomHex(int numBytes) {
    byte[] buf = new byte[numBytes];
    RANDOM.nextBytes(buf);
    return HexFormat.of().formatHex(buf);
  }
}
