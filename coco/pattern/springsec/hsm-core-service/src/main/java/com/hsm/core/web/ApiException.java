package com.hsm.core.web;

import org.springframework.http.HttpStatus;

/** Mirrors FastAPI's HTTPException -- a status code plus a "detail" message, caught by GlobalExceptionHandler. */
public class ApiException extends RuntimeException {

    private final HttpStatus status;
    private final String code;

    public ApiException(HttpStatus status, String message) {
        this(status, null, message);
    }

    /** {@code code} is a stable name for the reason, for clients to act on instead of the message. */
    public ApiException(HttpStatus status, String code, String message) {
        super(message);
        this.status = status;
        this.code = code;
    }

    /** The stable reason code, or null when this error has none. */
    public String getCode() {
        return code;
    }

    public HttpStatus getStatus() {
        return status;
    }
}
