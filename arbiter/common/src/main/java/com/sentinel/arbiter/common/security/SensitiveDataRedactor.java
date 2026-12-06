package com.sentinel.arbiter.common.security;

import java.util.regex.Pattern;

/** Redacts credentials, bearer tokens, and secrets before structured log output. */
public final class SensitiveDataRedactor {

  private static final Pattern BEARER_PATTERN =
      Pattern.compile("(?i)(Bearer\\s+)[A-Za-z0-9\\-._~+/]+=*");
  private static final Pattern SECRET_KV_PATTERN =
      Pattern.compile(
          "(?i)(client_secret|password|secret|authorization|token|private_key)([=:]\\s*\"?)([^\\s\",;&}]+)");

  private SensitiveDataRedactor() {}

  public static String redact(String input) {
    if (input == null || input.isEmpty()) {
      return input;
    }
    String masked = BEARER_PATTERN.matcher(input).replaceAll("$1[REDACTED]");
    return SECRET_KV_PATTERN.matcher(masked).replaceAll("$1$2[REDACTED]");
  }
}
