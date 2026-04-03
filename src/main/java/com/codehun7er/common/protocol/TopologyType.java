package com.codehun7er.common.protocol;

public enum TopologyType {
    MESH,
    RING,
    STAR;

    public static TopologyType fromCliValue(String value) {
        return switch (value.toLowerCase()) {
            case "mesh" -> MESH;
            case "ring" -> RING;
            case "star" -> STAR;
            default -> throw new IllegalArgumentException("Unknown topology: " + value + ". Expected: mesh, ring, star");
        };
    }
}
