package com.sentinel.arbiter.app.config;

import ch.qos.logback.classic.pattern.MessageConverter;
import ch.qos.logback.classic.spi.ILoggingEvent;
import com.sentinel.arbiter.common.security.SensitiveDataRedactor;

/**
 * Redacts sensitive secrets/tokens and escapes JSON string control characters for Logback output.
 */
public class RedactingJsonMessageConverter extends MessageConverter {

  @Override
  public String convert(ILoggingEvent event) {
    String sanitized = SensitiveDataRedactor.redact(super.convert(event));
    if (sanitized == null) {
      return "";
    }
    StringBuilder sb = new StringBuilder(sanitized.length() + 16);
    for (int i = 0; i < sanitized.length(); i++) {
      char c = sanitized.charAt(i);
      switch (c) {
        case '\\' -> sb.append("\\\\");
        case '"' -> sb.append("\\\"");
        case '\n' -> sb.append("\\n");
        case '\r' -> sb.append("\\r");
        case '\t' -> sb.append("\\t");
        default -> {
          if (c < 0x20) {
            sb.append(String.format("\\u%04x", (int) c));
          } else {
            sb.append(c);
          }
        }
      }
    }
    return sb.toString();
  }
}
