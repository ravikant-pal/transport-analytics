package com.ns.flink.process;

import com.ns.flink.model.EnrichedDeparture;
import com.ns.flink.model.TrainDeparture;
import com.ns.flink.util.StationMetadata;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Enriches train departure events with station metadata
 */
public class EnrichmentFunction extends ProcessFunction<TrainDeparture, EnrichedDeparture> {

    private static final Logger LOG = LoggerFactory.getLogger(EnrichmentFunction.class);

    @Override
    public void processElement(TrainDeparture departure, Context ctx, Collector<EnrichedDeparture> out) {
        try {
            // Get station metadata
            StationMetadata.StationInfo stationInfo = StationMetadata.getStation(departure.getStation());

            // Create enriched departure
            EnrichedDeparture enriched = new EnrichedDeparture(
                    stationInfo.getCode(),
                    stationInfo.getName(),
                    stationInfo.getCity(),
                    departure.getTrainCategory(),
                    extractTrainNumber(departure),
                    departure.getDirection(),
                    departure.getPlannedDeparture(),
                    departure.getActualDeparture(),
                    departure.getDelaySeconds(),
                    departure.getStatus(),
                    departure.getCancelled(),
                    System.currentTimeMillis()
            );

            out.collect(enriched);

        } catch (Exception e) {
            LOG.error("Failed to enrich departure: {}", departure, e);
        }
    }

    private String extractTrainNumber(TrainDeparture departure) {
        // Train number would be extracted from the trainCategory or additional fields
        // For now, use a placeholder or hash of direction
        return departure.getDirection() != null ?
               departure.getDirection().hashCode() + "" : "UNKNOWN";
    }
}