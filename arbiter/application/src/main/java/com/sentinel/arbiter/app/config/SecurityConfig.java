package com.sentinel.arbiter.app.config;

import com.nimbusds.jose.jwk.source.JWKSource;
import com.nimbusds.jose.proc.SecurityContext;
import com.sentinel.arbiter.rbacabac.JwtSigningKeyService;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtEncoder;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtEncoder;
import org.springframework.security.oauth2.server.authorization.config.annotation.web.configuration.OAuth2AuthorizationServerConfiguration;
import org.springframework.security.oauth2.server.authorization.config.annotation.web.configurers.OAuth2AuthorizationServerConfigurer;
import org.springframework.security.oauth2.server.authorization.settings.AuthorizationServerSettings;
import org.springframework.security.oauth2.server.authorization.token.JwtEncodingContext;
import org.springframework.security.oauth2.server.authorization.token.OAuth2TokenCustomizer;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;

@Configuration
@EnableWebSecurity
public class SecurityConfig {

  @Bean
  @Order(1)
  public SecurityFilterChain authorizationServerSecurityFilterChain(HttpSecurity http)
      throws Exception {
    OAuth2AuthorizationServerConfigurer authorizationServerConfigurer =
        OAuth2AuthorizationServerConfigurer.authorizationServer();
    http.securityMatcher(authorizationServerConfigurer.getEndpointsMatcher())
        .with(authorizationServerConfigurer, Customizer.withDefaults())
        .authorizeHttpRequests(authorize -> authorize.anyRequest().authenticated())
        .csrf(
            csrf ->
                csrf.ignoringRequestMatchers(authorizationServerConfigurer.getEndpointsMatcher()));
    return http.build();
  }

  @Bean
  @Order(2)
  public SecurityFilterChain apiSecurityFilterChain(
      HttpSecurity http, JwtDecoder jwtDecoder, Environment environment) throws Exception {
    boolean allowPublicPrometheus = environment.acceptsProfiles(Profiles.of("dev", "test"));
    http.csrf(csrf -> csrf.disable())
        .sessionManagement(sm -> sm.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
        .authorizeHttpRequests(
            auth -> {
              auth.requestMatchers("/actuator/health", "/actuator/health/**", "/oauth2/jwks")
                  .permitAll();
              if (allowPublicPrometheus) {
                auth.requestMatchers("/actuator/prometheus").permitAll();
              } else {
                auth.requestMatchers("/actuator/prometheus")
                    .hasAnyRole("PLATFORM_ADMIN", "METRICS_SCRAPER");
              }
              auth.anyRequest().authenticated();
            })
        .httpBasic(Customizer.withDefaults())
        .oauth2ResourceServer(oauth2 -> oauth2.jwt(jwt -> jwt.decoder(jwtDecoder)));
    return http.build();
  }

  @Bean
  public AuthorizationServerSettings authorizationServerSettings(SentinelProperties props) {
    String issuer =
        props.security() != null && props.security().issuerUri() != null
            ? props.security().issuerUri()
            : "https://arbiter.sentinel.local";
    return AuthorizationServerSettings.builder()
        .issuer(issuer)
        .jwkSetEndpoint("/oauth2/jwks")
        .tokenEndpoint("/oauth2/token")
        .build();
  }

  @Bean
  public JwtEncoder jwtEncoder(JwtSigningKeyService keyService) {
    keyService.ensureActiveKeyExists();
    return new NimbusJwtEncoder(keyService);
  }

  @Bean
  public JwtDecoder jwtDecoder(
      JWKSource<SecurityContext> jwkSource, SentinelProperties props, JdbcTemplate jdbc) {
    var decoder = OAuth2AuthorizationServerConfiguration.jwtDecoder(jwkSource);
    String issuer =
        props.security() != null && props.security().issuerUri() != null
            ? props.security().issuerUri()
            : "https://arbiter.sentinel.local";
    OAuth2TokenValidator<Jwt> defaultWithIssuer = JwtValidators.createDefaultWithIssuer(issuer);
    OAuth2TokenValidator<Jwt> audienceAndRevocation =
        token -> {
          if (token.getAudience() == null || !token.getAudience().contains("sentinel-api")) {
            return OAuth2TokenValidatorResult.failure(
                new OAuth2Error("invalid_token", "Missing required audience sentinel-api", null));
          }
          String jti = token.getId();
          String clientId = token.getClaimAsString("client_id");
          Integer revoked =
              jdbc.queryForObject(
                  """
                  SELECT COUNT(*) FROM revoked_tokens
                  WHERE expires_at > NOW()
                    AND ((token_jti IS NOT NULL AND token_jti = ?)
                      OR (client_id IS NOT NULL AND client_id = ?))
                  """,
                  Integer.class,
                  jti,
                  clientId);
          if (revoked != null && revoked > 0) {
            return OAuth2TokenValidatorResult.failure(
                new OAuth2Error("invalid_token", "Token or client has been revoked", null));
          }
          return OAuth2TokenValidatorResult.success();
        };
    if (decoder instanceof org.springframework.security.oauth2.jwt.NimbusJwtDecoder nimbus) {
      nimbus.setJwtValidator(
          new DelegatingOAuth2TokenValidator<>(defaultWithIssuer, audienceAndRevocation));
    }
    return decoder;
  }

  @Bean
  public OAuth2TokenCustomizer<JwtEncodingContext> jwtCustomizer() {
    return context -> {
      var client = context.getRegisteredClient();
      String tenantId =
          client.getScopes().stream()
              .filter(s -> s.startsWith("tenant:"))
              .map(s -> s.substring("tenant:".length()))
              .findFirst()
              .orElse("");
      context
          .getClaims()
          .id(UUID.randomUUID().toString())
          .audience(List.of("sentinel-api"))
          .claim("tenant_id", tenantId)
          .claim("client_id", client.getClientId())
          .claim("roles", List.of("API_CLIENT"));
    };
  }

  @Bean
  public UserDetailsService userDetailsService(
      SentinelProperties props, PasswordEncoder passwordEncoder) {
    String username =
        props.security() != null && props.security().adminUsername() != null
            ? props.security().adminUsername().trim()
            : "";
    String password =
        props.security() != null && props.security().adminPassword() != null
            ? props.security().adminPassword()
            : "";
    if (username.isBlank() || password.isBlank()) {
      throw new IllegalStateException(
          "sentinel.security.admin-username and sentinel.security.admin-password must be configured");
    }
    var admin =
        User.builder()
            .username(username)
            .password(passwordEncoder.encode(password))
            .roles("PLATFORM_ADMIN")
            .build();
    List<org.springframework.security.core.userdetails.UserDetails> users = new ArrayList<>();
    users.add(admin);
    String metricsUser =
        props.security().metricsUsername() != null ? props.security().metricsUsername().trim() : "";
    String metricsPass = props.security().metricsPassword();
    if (!metricsUser.isBlank()
        && !metricsUser.equals(username)
        && metricsPass != null
        && !metricsPass.isBlank()) {
      users.add(
          User.builder()
              .username(metricsUser)
              .password(passwordEncoder.encode(metricsPass))
              .roles("METRICS_SCRAPER")
              .build());
    }
    return new InMemoryUserDetailsManager(users);
  }
}
