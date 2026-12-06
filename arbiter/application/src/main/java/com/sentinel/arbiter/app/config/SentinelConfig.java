package com.sentinel.arbiter.app.config;

import com.sentinel.arbiter.common.security.UpstreamUrlValidator;
import com.sentinel.arbiter.common.time.TimeProvider;
import com.sentinel.arbiter.rbacabac.SentinelRegisteredClientRepository;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.crypto.bcrypt.BCryptPasswordEncoder;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.oauth2.server.authorization.settings.TokenSettings;

@Configuration
@EnableConfigurationProperties(SentinelProperties.class)
public class SentinelConfig {

  @Bean
  public TimeProvider timeProvider() {
    return TimeProvider.systemUtc();
  }

  @Bean
  public PasswordEncoder passwordEncoder() {
    return SentinelRegisteredClientRepository.rotationAwarePasswordEncoder(
        new BCryptPasswordEncoder());
  }

  @Bean
  public TokenSettings tokenSettings(SentinelProperties props) {
    long ttl =
        props.security() != null && props.security().tokenTtlMinutes() > 0
            ? props.security().tokenTtlMinutes()
            : 10L;
    return TokenSettings.builder().accessTokenTimeToLive(Duration.ofMinutes(ttl)).build();
  }

  @Bean
  public UpstreamUrlValidator upstreamUrlValidator(SentinelProperties props) {
    Set<String> trusted =
        props.security() != null && props.security().trustedUpstreamHosts() != null
            ? new HashSet<>(props.security().trustedUpstreamHosts())
            : Set.of("upstream", "localhost");
    boolean allowPrivate = props.security() != null && props.security().allowPrivateUpstreams();
    return new UpstreamUrlValidator(trusted, allowPrivate);
  }
}
