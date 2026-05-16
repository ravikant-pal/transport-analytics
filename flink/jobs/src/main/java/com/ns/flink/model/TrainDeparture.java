package com.ns.flink.model;

import java.io.Serializable;
import java.time.Instant;

/**
 * Train departure event from NS API
 */
public class TrainDeparture implements Serializable {
    private static final long serialVersionUID = 1L;

    private String station;
    private String trainCategory;
    private String direction;
    private String plannedDeparture;
    private String actualDeparture;
    private Integer delaySeconds;
    private String status;
    private Boolean cancelled;
    private Instant ingestedAt;

    public TrainDeparture() {}

    public TrainDeparture(String station, String trainCategory, String direction,
                          String plannedDeparture, String actualDeparture,
                          Integer delaySeconds, String status, Boolean cancelled,
                          Instant ingestedAt) {
        this.station = station;
        this.trainCategory = trainCategory;
        this.direction = direction;
        this.plannedDeparture = plannedDeparture;
        this.actualDeparture = actualDeparture;
        this.delaySeconds = delaySeconds;
        this.status = status;
        this.cancelled = cancelled;
        this.ingestedAt = ingestedAt;
    }

    // Getters and Setters
    public String getStation() { return station; }
    public void setStation(String station) { this.station = station; }

    public String getTrainCategory() { return trainCategory; }
    public void setTrainCategory(String trainCategory) { this.trainCategory = trainCategory; }

    public String getDirection() { return direction; }
    public void setDirection(String direction) { this.direction = direction; }

    public String getPlannedDeparture() { return plannedDeparture; }
    public void setPlannedDeparture(String plannedDeparture) { this.plannedDeparture = plannedDeparture; }

    public String getActualDeparture() { return actualDeparture; }
    public void setActualDeparture(String actualDeparture) { this.actualDeparture = actualDeparture; }

    public Integer getDelaySeconds() { return delaySeconds; }
    public void setDelaySeconds(Integer delaySeconds) { this.delaySeconds = delaySeconds; }

    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }

    public Boolean getCancelled() { return cancelled; }
    public void setCancelled(Boolean cancelled) { this.cancelled = cancelled; }

    public Instant getIngestedAt() { return ingestedAt; }
    public void setIngestedAt(Instant ingestedAt) { this.ingestedAt = ingestedAt; }

    @Override
    public String toString() {
        return "TrainDeparture{" +
                "station='" + station + '\'' +
                ", trainCategory='" + trainCategory + '\'' +
                ", direction='" + direction + '\'' +
                ", delaySeconds=" + delaySeconds +
                ", status='" + status + '\'' +
                ", cancelled=" + cancelled +
                '}';
    }
}