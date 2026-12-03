package com.hsm.testonly;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * For DenyByDefaultTest: an endpoint someone added without an access rule. Outside
 * com.hsm.core, so the application's component scan never picks it up; only the test
 * that imports it registers it.
 */
@RestController
public class UnruledEndpoint {

    @GetMapping({"/api/sensec/hsm/v1/admin/unruled", "/api/sensec/hsm/v2/admin/unruled"})
    public Map<String, String> secret() {
        return Map.of("secret", "served");
    }
}
