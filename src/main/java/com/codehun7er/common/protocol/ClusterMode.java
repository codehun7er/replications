package com.codehun7er.common.protocol;

public enum ClusterMode {
    SINGLE,
    MULTI;

    public static ClusterMode fromCliValue(String value) {
        return switch (value.toLowerCase()) {
            case "single" -> SINGLE;
            case "multi" -> MULTI;
            default -> throw new IllegalArgumentException("Unknown cluster mode: " + value + ". Expected: single, multi");
        };
    }
}
