package com.codehun7er.common.protocol;

public enum ClusterMode {
    SINGLE,
    MULTI,
    LEADERLESS;

    public static ClusterMode fromCliValue(String value) {
        return switch (value.toLowerCase()) {
            case "single" -> SINGLE;
            case "multi" -> MULTI;
            case "leaderless" -> LEADERLESS;
            default -> throw new IllegalArgumentException("Unknown cluster mode: " + value + ". Expected: single, multi, leaderless");
        };
    }
}
