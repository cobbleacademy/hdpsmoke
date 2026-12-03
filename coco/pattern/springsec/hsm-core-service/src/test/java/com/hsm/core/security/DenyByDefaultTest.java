package com.hsm.core.security;

import com.hsm.core.config.HsmProperties;
import com.hsm.testonly.UnruledEndpoint;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.TestRestTemplate;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureTestRestTemplate;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * SecurityConfig refuses by default: an endpoint a controller serves but that has no
 * hsm.security.access-rules entry is never served open, with or without a token. A path
 * nothing serves stays a 404 (the client-visible contract), and the open paths (health,
 * docs, demo) stay open.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureTestRestTemplate
@ActiveProfiles("demo")
@Import(UnruledEndpoint.class)
class DenyByDefaultTest {

    @DynamicPropertySource
    static void overrideDatasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",
                () -> "jdbc:h2:mem:denydefault-" + System.nanoTime() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1");
    }

    @Autowired
    private TestRestTemplate rest;

    @ParameterizedTest
    @ValueSource(strings = {"/api/sensec/hsm/v1/admin/unruled", "/api/sensec/hsm/v2/admin/unruled"})
    void anEndpointWithoutAnAccessRuleIsRefusedWithoutAToken(String path) {
        ResponseEntity<String> response = rest.getForEntity(path, String.class);

        assertThat(response.getStatusCode().value()).isEqualTo(401);
        assertThat(response.getBody()).isEqualTo("{\"detail\":\"Bearer token required\"}");
    }

    @Test
    void anEndpointWithoutAnAccessRuleIsRefusedEvenWithAValidToken() {
        HttpHeaders h = new HttpHeaders();
        h.set("Authorization", "Bearer demo-token-ops-admin");
        h.set("X-App-ID", "ops-admin");
        ResponseEntity<String> response = rest.exchange("/api/sensec/hsm/v1/admin/unruled", HttpMethod.GET,
                new HttpEntity<>(h), String.class);

        assertThat(response.getStatusCode().value()).isIn(401, 403);
        assertThat(response.getBody()).doesNotContain("served");
    }

    @Test
    void aRuledEndpointCalledWithAnotherMethodIsRefusedNotServed() {
        ResponseEntity<String> response = rest.getForEntity("/api/sensec/hsm/v1/encrypt", String.class);

        assertThat(response.getStatusCode().value()).isEqualTo(401);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/api/sensec/hsm/v1/admin/health", "/api/sensec/hsm/v2/admin/health"})
    void theHealthCheckStaysOpen(String path) {
        assertThat(rest.getForEntity(path, String.class).getStatusCode().value()).isEqualTo(200);
    }

    @ParameterizedTest
    @ValueSource(strings = {"/api/sensec/hsm/v1/admin/health/details", "/api/sensec/hsm/v2/admin/health/details"})
    void theHealthDetailsAreNotOpen(String path) {
        ResponseEntity<String> response = rest.getForEntity(path, String.class);

        assertThat(response.getStatusCode().value()).isEqualTo(401);
        assertThat(response.getBody()).doesNotContain("reachable");
    }

    @Test
    void theDemoPagesStayOpenInDemoMode() {
        assertThat(rest.getForEntity("/api/sensec/hsm/v1/demo/apps", String.class).getStatusCode().value())
                .isEqualTo(200);
        assertThat(rest.getForEntity("/api/sensec/hsm/style.css", String.class).getStatusCode().value())
                .isEqualTo(200);
    }

    @Test
    void theDocsStayOpenWhileEnabled() {
        assertThat(rest.getForEntity("/api/sensec/hsm/v1/openapi", String.class).getStatusCode().value())
                .isEqualTo(200);
        assertThat(rest.getForEntity("/api/sensec/hsm/v2/openapi", String.class).getStatusCode().value())
                .isEqualTo(200);
    }

    @Test
    void openPathsFollowWhatIsSwitchedOn() {
        Environment off = new MockEnvironment()
                .withProperty("springdoc.api-docs.enabled", "false")
                .withProperty("springdoc.swagger-ui.enabled", "false");
        List<String> docsOff = SecurityConfig.openPaths(properties, off);
        assertThat(docsOff).containsExactly("/api/sensec/hsm/v1/admin/health",
                "/api/sensec/hsm/v2/admin/health",
                "/", "/api/sensec/hsm/", "/api/sensec/hsm/*.html", "/api/sensec/hsm/*.css", "/api/sensec/hsm/*.js",
                "/api/sensec/hsm/v1/demo/**");   // this context runs in demo mode
        assertThat(docsOff).noneMatch(p -> p.contains("openapi") || p.contains("swagger") || p.endsWith("/docs"));
    }

    @Autowired
    private HsmProperties properties;
}
