package com.codehun7er.common.protocol;

public enum WriteQuorumMode {
    STRICT,
    SLOPPY;

    public static WriteQuorumMode fromCliValue(String value) {
        return switch (value.toLowerCase()) {
            case "strict" -> STRICT;
            case "sloppy" -> SLOPPY;
            default -> throw new IllegalArgumentException("Unknown write quorum mode: " + value + ". Expected: strict, sloppy");
        };
    }
}
