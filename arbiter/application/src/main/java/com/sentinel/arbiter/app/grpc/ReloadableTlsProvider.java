package com.sentinel.arbiter.app.grpc;

import com.sentinel.arbiter.app.config.SecurityStartupValidator;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedKeyManager;
import javax.net.ssl.X509ExtendedTrustManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reloadable PEM KeyManager and TrustManager allowing zero-restart mTLS certificate rotation on
 * Arbiter's gRPC server.
 */
public final class ReloadableTlsProvider {

  private static final Logger log = LoggerFactory.getLogger(ReloadableTlsProvider.class);

  private final Path certChainPath;
  private final Path privateKeyPath;
  private final Path trustCaPath;
  private final AtomicReference<X509ExtendedKeyManager> keyManagerRef = new AtomicReference<>();
  private final AtomicReference<X509ExtendedTrustManager> trustManagerRef = new AtomicReference<>();
  private volatile long lastCertMtime = -1L;
  private volatile long lastKeyMtime = -1L;
  private volatile long lastCaMtime = -1L;

  public ReloadableTlsProvider(Path certChainPath, Path privateKeyPath, Path trustCaPath) {
    this.certChainPath = certChainPath;
    this.privateKeyPath = privateKeyPath;
    this.trustCaPath = trustCaPath;
    reloadIfChanged();
  }

  public synchronized void reloadIfChanged() {
    try {
      long certM = Files.getLastModifiedTime(certChainPath).toMillis();
      long keyM = Files.getLastModifiedTime(privateKeyPath).toMillis();
      long caM = Files.getLastModifiedTime(trustCaPath).toMillis();
      if (certM == lastCertMtime && keyM == lastKeyMtime && caM == lastCaMtime) {
        return;
      }

      SecurityStartupValidator.assertSecurePrivateKeyPermissions(privateKeyPath);
      List<X509Certificate> chain = parseCertificates(Files.readString(certChainPath));
      SecurityStartupValidator.assertSecurePrivateKeyPermissions(privateKeyPath);
      PrivateKey privKey = parsePrivateKey(Files.readString(privateKeyPath));
      List<X509Certificate> caCerts = parseCertificates(Files.readString(trustCaPath));

      KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
      ks.load(null, null);
      char[] empty = new char[0];
      ks.setKeyEntry("server", privKey, empty, chain.toArray(Certificate[]::new));
      KeyManagerFactory kmf =
          KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
      kmf.init(ks, empty);
      for (KeyManager km : kmf.getKeyManagers()) {
        if (km instanceof X509ExtendedKeyManager xkm) {
          keyManagerRef.set(xkm);
          break;
        }
      }

      KeyStore ts = KeyStore.getInstance(KeyStore.getDefaultType());
      ts.load(null, null);
      for (int i = 0; i < caCerts.size(); i++) {
        ts.setCertificateEntry("ca-" + i, caCerts.get(i));
      }
      TrustManagerFactory tmf =
          TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
      tmf.init(ts);
      for (TrustManager tm : tmf.getTrustManagers()) {
        if (tm instanceof X509ExtendedTrustManager xtm) {
          trustManagerRef.set(xtm);
          break;
        }
      }

      lastCertMtime = certM;
      lastKeyMtime = keyM;
      lastCaMtime = caM;
      log.info("Loaded/reloaded Arbiter gRPC mTLS certificate chain and trust store");
    } catch (Exception ex) {
      if (keyManagerRef.get() == null || trustManagerRef.get() == null) {
        throw new IllegalStateException("Failed to initialize mTLS certificates", ex);
      }
      log.warn(
          "Failed reloading mTLS certificates, retaining previous active certs: {}",
          ex.getMessage());
    }
  }

  public X509ExtendedKeyManager keyManager() {
    return new X509ExtendedKeyManager() {
      @Override
      public String[] getClientAliases(String keyType, Principal[] issuers) {
        return keyManagerRef.get().getClientAliases(keyType, issuers);
      }

      @Override
      public String chooseClientAlias(String[] keyType, Principal[] issuers, Socket socket) {
        return keyManagerRef.get().chooseClientAlias(keyType, issuers, socket);
      }

      @Override
      public String[] getServerAliases(String keyType, Principal[] issuers) {
        return keyManagerRef.get().getServerAliases(keyType, issuers);
      }

      @Override
      public String chooseServerAlias(String keyType, Principal[] issuers, Socket socket) {
        return keyManagerRef.get().chooseServerAlias(keyType, issuers, socket);
      }

      @Override
      public String chooseEngineServerAlias(String keyType, Principal[] issuers, SSLEngine engine) {
        return keyManagerRef.get().chooseEngineServerAlias(keyType, issuers, engine);
      }

      @Override
      public X509Certificate[] getCertificateChain(String alias) {
        return keyManagerRef.get().getCertificateChain(alias);
      }

      @Override
      public PrivateKey getPrivateKey(String alias) {
        return keyManagerRef.get().getPrivateKey(alias);
      }
    };
  }

  public X509ExtendedTrustManager trustManager() {
    return new X509ExtendedTrustManager() {
      @Override
      public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
          throws java.security.cert.CertificateException {
        trustManagerRef.get().checkClientTrusted(chain, authType, socket);
      }

      @Override
      public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
          throws java.security.cert.CertificateException {
        trustManagerRef.get().checkServerTrusted(chain, authType, socket);
      }

      @Override
      public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
          throws java.security.cert.CertificateException {
        trustManagerRef.get().checkClientTrusted(chain, authType, engine);
      }

      @Override
      public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
          throws java.security.cert.CertificateException {
        trustManagerRef.get().checkServerTrusted(chain, authType, engine);
      }

      @Override
      public void checkClientTrusted(X509Certificate[] chain, String authType)
          throws java.security.cert.CertificateException {
        trustManagerRef.get().checkClientTrusted(chain, authType);
      }

      @Override
      public void checkServerTrusted(X509Certificate[] chain, String authType)
          throws java.security.cert.CertificateException {
        trustManagerRef.get().checkServerTrusted(chain, authType);
      }

      @Override
      public X509Certificate[] getAcceptedIssuers() {
        return trustManagerRef.get().getAcceptedIssuers();
      }
    };
  }

  private static List<X509Certificate> parseCertificates(String pem) throws Exception {
    CertificateFactory cf = CertificateFactory.getInstance("X.509");
    List<X509Certificate> out = new ArrayList<>();
    try (ByteArrayInputStream bais =
        new ByteArrayInputStream(pem.getBytes(StandardCharsets.UTF_8))) {
      for (Certificate c : cf.generateCertificates(bais)) {
        out.add((X509Certificate) c);
      }
    }
    if (out.isEmpty()) {
      throw new IOException("No X509 certificates found in PEM");
    }
    return out;
  }

  private static PrivateKey parsePrivateKey(String pem) throws Exception {
    String clean =
        pem.replace("-----BEGIN PRIVATE KEY-----", "")
            .replace("-----END PRIVATE KEY-----", "")
            .replaceAll("\\s+", "");
    byte[] der = Base64.getDecoder().decode(clean);
    PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(der);
    try {
      return KeyFactory.getInstance("RSA").generatePrivate(spec);
    } catch (Exception ignored) {
      return KeyFactory.getInstance("EC").generatePrivate(spec);
    }
  }
}
