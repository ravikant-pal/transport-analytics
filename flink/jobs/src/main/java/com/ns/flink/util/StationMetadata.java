package com.ns.flink.util;

import java.util.HashMap;
import java.util.Map;

/**
 * Station metadata lookup for enrichment
 * In production, this would be loaded from a database or config service
 */
public class StationMetadata {

    private static final Map<String, StationInfo> STATIONS = new HashMap<>();

    static {
        // Major Dutch stations - can be extended to 10+ stations
        STATIONS.put("ASD", new StationInfo("ASD", "Amsterdam Centraal", "Amsterdam"));
        STATIONS.put("RTD", new StationInfo("RTD", "Rotterdam Centraal", "Rotterdam"));
        STATIONS.put("UT", new StationInfo("UT", "Utrecht Centraal", "Utrecht"));
        STATIONS.put("EHV", new StationInfo("EHV", "Eindhoven Centraal", "Eindhoven"));
        STATIONS.put("DH", new StationInfo("DH", "Den Haag Centraal", "Den Haag"));
        STATIONS.put("ASDM", new StationInfo("ASDM", "Amsterdam Muiderpoort", "Amsterdam"));
        STATIONS.put("ASDZ", new StationInfo("ASDZ", "Amsterdam Sloterdijk", "Amsterdam"));
        STATIONS.put("GSB", new StationInfo("GSB", "Gouda", "Gouda"));
        STATIONS.put("HL", new StationInfo("HL", "Hilversum", "Hilversum"));
        STATIONS.put("ALM", new StationInfo("ALM", "Almere Centrum", "Almere"));
        STATIONS.put("ZWN", new StationInfo("ZWN", "Zaandam", "Zaandam"));
        STATIONS.put("SCH", new StationInfo("SCH", "Schiphol Airport", "Schiphol"));
    }

    public static StationInfo getStation(String code) {
        return STATIONS.getOrDefault(code, new StationInfo(code, code + " Station", "Unknown"));
    }

    public static boolean isValidStation(String code) {
        return STATIONS.containsKey(code);
    }

    public static int getStationCount() {
        return STATIONS.size();
    }

    public static class StationInfo {
        private final String code;
        private final String name;
        private final String city;

        public StationInfo(String code, String name, String city) {
            this.code = code;
            this.name = name;
            this.city = city;
        }

        public String getCode() { return code; }
        public String getName() { return name; }
        public String getCity() { return city; }
    }
}