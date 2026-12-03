package com.hsm.core.security;

import com.hsm.core.audit.AuditLogger;
import com.hsm.core.auth.AppRegistryService;
import com.hsm.core.auth.JwtValidator;
import com.hsm.core.config.HsmProperties;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpMethod;
import org.springframework.lang.Nullable;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.UsernamePasswordAuthenticationFilter;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.servlet.mvc.method.annotation.RequestMappingHandlerMapping;
import org.springframework.web.util.ServletRequestPathUtils;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;

/**
 * Declarative, externally-configured authorization: hsm.security.access-rules
 * (application.yml, bound by HsmSecurityProperties) is the single source of
 * truth for which endpoints require which authority. Authentication itself is
 * handled by JwtAppIdAuthenticationFilter, inserted ahead of Spring Security's
 * own filters. Stateless bearer-token API: no CSRF, no sessions, no
 * form-login/http-basic (the demo UI sends Authorization headers via fetch(),
 * never relies on a cookie). Deny by default: a path with no access rule is open
 * only if {@link #openPaths} lists it, else refused.
 */
@Configuration
public class SecurityConfig {

    @Bean
    public JwtAppIdAuthenticationFilter jwtAppIdAuthenticationFilter(
            JwtValidator jwtValidator,
            AppRegistryService appRegistry,
            AuditLogger auditLogger,
            HsmSecurityProperties securityProperties,
            HsmProperties properties
    ) {
        return new JwtAppIdAuthenticationFilter(
                jwtValidator, appRegistry, auditLogger, securityProperties, properties.service().apiPrefixes());
    }

    @Bean
    @ConditionalOnProperty(prefix = "hsm.security", name = "mtls-enabled", havingValue = "true")
    public MtlsAppIdAuthenticationFilter mtlsAppIdAuthenticationFilter(
            AppRegistryService appRegistry,
            AuditLogger auditLogger,
            HsmSecurityProperties securityProperties,
            HsmProperties properties
    ) {
        return new MtlsAppIdAuthenticationFilter(
                appRegistry, auditLogger, securityProperties, properties.service().apiPrefixes());
    }

    @Bean
    public HsmAccessDeniedHandler hsmAccessDeniedHandler(
            HsmSecurityProperties securityProperties, HsmProperties properties, AuditLogger auditLogger) {
        return new HsmAccessDeniedHandler(securityProperties, properties, auditLogger);
    }

    @Bean
    public SecurityFilterChain securityFilterChain(
            HttpSecurity http,
            JwtAppIdAuthenticationFilter authFilter,
            @Autowired(required = false) @Nullable MtlsAppIdAuthenticationFilter mtlsAuthFilter,
            HsmAccessDeniedHandler accessDeniedHandler,
            HsmSecurityProperties securityProperties,
            HsmProperties properties,
            Environment env,
            @Qualifier("requestMappingHandlerMapping") ObjectProvider<RequestMappingHandlerMapping> controllers
    ) throws Exception {
        List<String> openPaths = openPaths(properties, env);

        http
                .csrf(AbstractHttpConfigurer::disable)
                .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .formLogin(AbstractHttpConfigurer::disable)
                .httpBasic(AbstractHttpConfigurer::disable)
                .authorizeHttpRequests(auth -> {
                    // Internal dispatches of a request that was already authorized: the
                    // v2 spec forwards to springdoc's path, the demo UI forwards to its
                    // index.html, and errors go to /error.
                    auth.dispatcherTypeMatchers(DispatcherType.FORWARD, DispatcherType.ERROR).permitAll();
                    // Every rule applies under BOTH prefixes: a v2 path missing here would fall
                    // through to denyAll() below.
                    for (String prefix : properties.service().apiPrefixes()) {
                        for (HsmSecurityProperties.AccessRule rule : securityProperties.accessRules()) {
                            String pattern = prefix + rule.pattern();
                            String[] authorities = rule.authorities().toArray(new String[0]);
                            for (String method : rule.methods()) {
                                auth.requestMatchers(HttpMethod.valueOf(method), pattern).hasAnyAuthority(authorities);
                            }
                        }
                    }
                    // Deny by default: only the paths below are open without a rule. A new
                    // endpoint without an access rule is refused (401), never served open;
                    // a path nothing handles stays 404 (HsmAuthenticationEntryPoint).
                    for (String path : openPaths) {
                        auth.requestMatchers(path).permitAll();
                    }
                    auth.anyRequest().denyAll();
                })
                .exceptionHandling(ex -> ex
                        .authenticationEntryPoint(new HsmAuthenticationEntryPoint(request -> mapped(controllers.getObject(), request)))
                        .accessDeniedHandler(accessDeniedHandler)
                )
                // The correlation-id filter is hsm-chassis-web's RequestIdFilter: a servlet
                // filter at highest precedence, so it runs before this whole chain and even
                // an authentication failure's audit/log lines carry the id.
                .addFilterBefore(authFilter, UsernamePasswordAuthenticationFilter.class);

        // Runs ahead of the JWT filter: if a client certificate authenticates
        // successfully, JwtAppIdAuthenticationFilter's own early-exit guard (skip if
        // SecurityContext already has an Authentication) means the request never
        // needs a bearer token at all. Only present when hsm.security.mtls-enabled=true.
        if (mtlsAuthFilter != null) {
            http.addFilterBefore(mtlsAuthFilter, JwtAppIdAuthenticationFilter.class);
        }

        return http.build();
    }

    /** Whether a controller maps the request's path (with any HTTP method). */
    static boolean mapped(RequestMappingHandlerMapping controllers, HttpServletRequest request) {
        try {
            if (!ServletRequestPathUtils.hasParsedRequestPath(request)) {
                ServletRequestPathUtils.parseAndCache(request);
            }
            return controllers.getHandler(request) != null;
        } catch (HttpRequestMethodNotSupportedException e) {
            return true;   // the path is mapped, for another method
        } catch (Exception e) {
            return true;   // can't tell: refuse (401) rather than claim it doesn't exist
        }
    }

    /**
     * The paths open without a token, each only while what it serves is switched on:
     * the health check (Kubernetes probes) under both prefixes; the API docs while
     * springdoc is enabled; the demo endpoints and demo UI while demo-mode is on.
     * Everything else needs a matching hsm.security.access-rules entry.
     */
    static List<String> openPaths(HsmProperties properties, Environment env) {
        List<String> prefixes = properties.service().apiPrefixes();
        String v1 = properties.service().apiV1Prefix();
        List<String> open = new ArrayList<>();
        for (String prefix : prefixes) {
            open.add(prefix + "/admin/health");
        }
        if (env.getProperty("springdoc.api-docs.enabled", Boolean.class, true)) {
            String docs = env.getProperty("springdoc.api-docs.path", "/v3/api-docs");
            open.addAll(List.of(docs, docs + "/**", docs + ".yaml", docs + ".yaml/**"));
            for (String prefix : prefixes) {
                open.addAll(List.of(prefix + "/openapi", prefix + "/openapi.yaml"));
            }
        }
        if (env.getProperty("springdoc.swagger-ui.enabled", Boolean.class, true)) {
            String ui = env.getProperty("springdoc.swagger-ui.path", "/swagger-ui.html");
            open.addAll(List.of(ui, v1 + "/swagger-ui/**"));
            for (String prefix : prefixes) {
                open.add(prefix + "/docs");
            }
        }
        if (properties.demoMode()) {
            int lastSlash = v1.lastIndexOf('/');
            String uiRoot = lastSlash > 0 ? v1.substring(0, lastSlash) : "";
            // DemoUiConfig: "/" redirects to <uiRoot>/, which serves index.html and its
            // assets straight from classpath:/static (one path segment, no subfolders).
            open.addAll(List.of("/", uiRoot + "/", uiRoot + "/*.html", uiRoot + "/*.css", uiRoot + "/*.js",
                    v1 + "/demo/**"));
        }
        return List.copyOf(new LinkedHashSet<>(open));
    }
}
