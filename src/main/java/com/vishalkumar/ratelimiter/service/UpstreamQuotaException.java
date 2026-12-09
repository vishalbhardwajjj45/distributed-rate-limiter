package com.vishalkumar.ratelimiter.service;

public class UpstreamQuotaException extends RuntimeException {

    private final int statusCode;

    public UpstreamQuotaException(int statusCode, String message) {
        super(message);
        this.statusCode = statusCode;
    }

    public int getStatusCode() {
        return statusCode;
    }
}
