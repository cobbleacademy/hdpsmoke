package com.hsm.core.dto;

import com.fasterxml.jackson.annotation.JsonView;
import com.hsm.core.web.ResponseViews;

import java.util.List;

public record DekUnwrapResponse(
        @JsonView(ResponseViews.Minimal.class) List<DekUnwrapResultItem> items
) {
}
