package com.hsm.core.dto;

import com.fasterxml.jackson.annotation.JsonView;
import com.hsm.core.web.ResponseViews;

import java.util.List;

// In ResponseDetailBodyAdvice's viewed set so the V16 policy fields on each item
// appear only with X-Response-Detail: full (see DekIssueResultItem).
public record DekIssueResponse(
        @JsonView(ResponseViews.Minimal.class) List<DekIssueResultItem> items
) {
}
