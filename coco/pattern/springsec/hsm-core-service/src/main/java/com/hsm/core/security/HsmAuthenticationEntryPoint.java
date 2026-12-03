package com.hsm.core.security;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.MediaType;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.web.AuthenticationEntryPoint;

import java.io.IOException;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Answers a request that reached authorization with no credentials.
 * JwtAppIdAuthenticationFilter writes its own 401 (with a specific audit reason) for
 * every path an access rule protects, so this sees the rest: paths SecurityConfig
 * refuses by default.
 *
 * <p>A path no controller handles stays a 404 {"detail":"Not found"}, as it was before
 * deny-by-default (part of the client-visible contract, COMPATIBILITY_CONTRACT.md). A
 * path a controller does handle but that has no access rule is refused with 401: an
 * endpoint someone added without a rule is never served open.
 */
public class HsmAuthenticationEntryPoint implements AuthenticationEntryPoint {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Predicate<HttpServletRequest> handled;

    /** {@code handled}: whether a controller maps this request's path. */
    public HsmAuthenticationEntryPoint(Predicate<HttpServletRequest> handled) {
        this.handled = handled;
    }

    @Override
    public void commence(HttpServletRequest request, HttpServletResponse response, AuthenticationException authException)
            throws IOException {
        boolean notFound = !handled.test(request);
        response.setStatus(notFound ? HttpServletResponse.SC_NOT_FOUND : HttpServletResponse.SC_UNAUTHORIZED);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.getWriter().write(MAPPER.writeValueAsString(
                Map.of("detail", notFound ? "Not found" : "Bearer token required")));
    }
}
