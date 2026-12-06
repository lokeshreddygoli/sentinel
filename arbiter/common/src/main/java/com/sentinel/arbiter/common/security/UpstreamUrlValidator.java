package com.sentinel.arbiter.common.security;

import com.sentinel.arbiter.common.exception.UnsafeUpstreamException;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Locale;
import java.util.Set;

/**
 * Validates configured upstream URLs against SSRF risks while supporting explicit trusted
 * container/service allowlists (for Docker Compose / internal upstream deployments).
 */
public final class UpstreamUrlValidator {

  private static final Set<String> ALLOWED_SCHEMES = Set.of("http", "https");
  private static final Set<String> BLOCKED_METADATA_HOSTS =
      Set.of("169.254.169.254", "metadata.google.internal", "100.100.100.200");

  private final Set<String> trustedHosts;
  private final boolean allowPrivateNetworks;

  public UpstreamUrlValidator(Set<String> trustedHosts, boolean allowPrivateNetworks) {
    this.trustedHosts =
        trustedHosts == null
            ? Set.of()
            : trustedHosts.stream()
                .map(h -> h.trim().toLowerCase(Locale.ROOT))
                .filter(h -> !h.isEmpty())
                .collect(java.util.stream.Collectors.toUnmodifiableSet());
    this.allowPrivateNetworks = allowPrivateNetworks;
  }

  public URI validate(String rawUrl) {
    if (rawUrl == null || rawUrl.isBlank()) {
      throw new UnsafeUpstreamException("Upstream URL must not be blank");
    }
    URI uri;
    try {
      uri = new URI(rawUrl.trim());
    } catch (URISyntaxException ex) {
      throw new UnsafeUpstreamException("Malformed upstream URL");
    }

    String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
    if (!ALLOWED_SCHEMES.contains(scheme)) {
      throw new UnsafeUpstreamException("Upstream scheme must be http or https");
    }
    if (uri.getUserInfo() != null && !uri.getUserInfo().isEmpty()) {
      throw new UnsafeUpstreamException("Upstream URL must not contain userinfo credentials");
    }
    String host = uri.getHost();
    if (host == null || host.isBlank()) {
      throw new UnsafeUpstreamException("Upstream URL must contain a valid host");
    }
    String normalizedHost = host.toLowerCase(Locale.ROOT);
    if (BLOCKED_METADATA_HOSTS.contains(normalizedHost)) {
      throw new UnsafeUpstreamException("Cloud metadata endpoints are blocked as upstream targets");
    }

    if (trustedHosts.contains(normalizedHost)) {
      return uri;
    }

    if (!trustedHosts.isEmpty() && !allowPrivateNetworks) {
      throw new UnsafeUpstreamException(
          "Upstream host '" + normalizedHost + "' is not in the trusted allowlist");
    }

    if (!allowPrivateNetworks) {
      try {
        InetAddress addr = InetAddress.getByName(normalizedHost);
        if (addr.isAnyLocalAddress()
            || addr.isLoopbackAddress()
            || addr.isLinkLocalAddress()
            || addr.isSiteLocalAddress()
            || addr.isMulticastAddress()) {
          throw new UnsafeUpstreamException(
              "Private/loopback/link-local upstream host is blocked: " + normalizedHost);
        }
      } catch (UnsafeUpstreamException ex) {
        throw ex;
      } catch (Exception ex) {
        // Non-resolvable hostnames fail unless explicitly allowlisted
        throw new UnsafeUpstreamException("Unable to validate upstream host: " + normalizedHost);
      }
    }
    return uri;
  }
}
