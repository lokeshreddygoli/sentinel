package com.sentinel.arbiter.app.grpc;

import com.sentinel.arbiter.app.config.SentinelProperties;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.security.MessageDigest;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.Collection;
import java.util.List;
import javax.naming.ldap.LdapName;
import javax.naming.ldap.Rdn;
import javax.net.ssl.SSLSession;
import org.springframework.stereotype.Component;

/**
 * Authenticates every control-plane gRPC call via mTLS X.509 client identity or (in isolated dev
 * mode only) shared gateway credentials, binding the verified gateway ID into the gRPC Context.
 */
@Component
public class GatewayAuthServerInterceptor implements ServerInterceptor {

  public static final Context.Key<String> GATEWAY_ID_CTX = Context.key("sentinel-gateway-id");
  public static final Metadata.Key<String> GATEWAY_ID_HEADER =
      Metadata.Key.of("x-sentinel-gateway-id", Metadata.ASCII_STRING_MARSHALLER);
  public static final Metadata.Key<String> GATEWAY_SECRET_HEADER =
      Metadata.Key.of("x-sentinel-gateway-secret", Metadata.ASCII_STRING_MARSHALLER);

  private final SentinelProperties properties;

  public GatewayAuthServerInterceptor(SentinelProperties properties) {
    this.properties = properties;
  }

  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
      ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
    // Allow standard gRPC health probe without gateway identity.
    String method = call.getMethodDescriptor().getFullMethodName();
    if (method.startsWith("grpc.health.v1.Health/")) {
      return next.startCall(call, headers);
    }

    String authenticatedGateway = extractMtlsGatewayIdentity(call);
    if (authenticatedGateway == null) {
      var grpc = properties.grpc();
      boolean allowDev = grpc != null && grpc.allowInsecureDevAuth();
      if (!allowDev) {
        call.close(
            Status.UNAUTHENTICATED.withDescription(
                "mTLS client certificate required for Arbiter gRPC"),
            new Metadata());
        return new ServerCall.Listener<>() {};
      }
      String headerId = headers.get(GATEWAY_ID_HEADER);
      String headerSecret = headers.get(GATEWAY_SECRET_HEADER);
      String expectedSecret = grpc.sharedSecret();
      if (headerId == null
          || headerId.isBlank()
          || expectedSecret == null
          || expectedSecret.isBlank()
          || headerSecret == null
          || !constantTimeEquals(expectedSecret, headerSecret)) {
        call.close(
            Status.UNAUTHENTICATED.withDescription("Missing or invalid gateway RPC credentials"),
            new Metadata());
        return new ServerCall.Listener<>() {};
      }
      authenticatedGateway = headerId.trim();
    }

    Context bound = Context.current().withValue(GATEWAY_ID_CTX, authenticatedGateway);
    return Contexts.interceptCall(bound, call, headers, next);
  }

  public static void requireMatchingGateway(String requestedGatewayId) {
    String bound = GATEWAY_ID_CTX.get();
    if (bound == null || bound.isBlank()) {
      throw Status.UNAUTHENTICATED
          .withDescription("Unauthenticated gateway context")
          .asRuntimeException();
    }
    if (requestedGatewayId == null || requestedGatewayId.isBlank()) {
      throw Status.INVALID_ARGUMENT.withDescription("gateway_id is required").asRuntimeException();
    }
    if (!bound.equals(requestedGatewayId.trim())) {
      throw Status.PERMISSION_DENIED
          .withDescription(
              "Gateway identity mismatch: authenticated as '"
                  + bound
                  + "' but requested '"
                  + requestedGatewayId
                  + "'")
          .asRuntimeException();
    }
  }

  private static String extractMtlsGatewayIdentity(ServerCall<?, ?> call) {
    SSLSession session = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
    if (session == null) {
      return null;
    }
    try {
      Certificate[] certs = session.getPeerCertificates();
      if (certs == null || certs.length == 0 || !(certs[0] instanceof X509Certificate x509)) {
        return null;
      }
      Collection<List<?>> sans = x509.getSubjectAlternativeNames();
      if (sans != null) {
        for (List<?> san : sans) {
          if (san.size() >= 2 && san.get(1) instanceof String val) {
            // Support URI SAN spiffe://sentinel/gateway/<id> or DNS SAN <id>
            if (val.startsWith("spiffe://sentinel/gateway/")) {
              return val.substring("spiffe://sentinel/gateway/".length());
            }
          }
        }
      }
      LdapName dn = new LdapName(x509.getSubjectX500Principal().getName());
      for (Rdn rdn : dn.getRdns()) {
        if ("CN".equalsIgnoreCase(rdn.getType()) && rdn.getValue() != null) {
          return rdn.getValue().toString().trim();
        }
      }
      return null;
    } catch (Exception ex) {
      return null;
    }
  }

  private static boolean constantTimeEquals(String a, String b) {
    return MessageDigest.isEqual(
        a.getBytes(java.nio.charset.StandardCharsets.UTF_8),
        b.getBytes(java.nio.charset.StandardCharsets.UTF_8));
  }
}
