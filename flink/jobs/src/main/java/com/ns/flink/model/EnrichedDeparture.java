package com.ns.flink.model;

import java.io.Serializable;

/**
 * Enriched train departure with station metadata
 */
public class EnrichedDeparture implements Serializable {
    private static final long serialVersionUID = 1L;

    private String stationCode;
    private String stationName;
    private String stationCity;
    private String trainCategory;
    private String trainNumber;
    private String direction;
    private String plannedDeparture;
    private String actualDeparture;
    private Integer delaySeconds;
    private String status;
    private Boolean cancelled;
    private Long processingTimestamp;
    private Boolean isDelayed;       // > 60 seconds
    private Boolean isSeverelyDelayed; // > 5 minutes
    private Boolean isCancelled;

    public EnrichedDeparture() {}

    public EnrichedDeparture(String stationCode, String stationName, String stationCity,
                             String trainCategory, String trainNumber, String direction,
                             String plannedDeparture, String actualDeparture,
                             Integer delaySeconds, String status, Boolean cancelled,
                             Long processingTimestamp) {
        this.stationCode = stationCode;
        this.stationName = stationName;
        this.stationCity = stationCity;
        this.trainCategory = trainCategory;
        this.trainNumber = trainNumber;
        this.direction = direction;
        this.plannedDeparture = plannedDeparture;
        this.actualDeparture = actualDeparture;
        this.delaySeconds = delaySeconds;
        this.status = status;
        this.cancelled = cancelled;
        this.processingTimestamp = processingTimestamp;
        this.isDelayed = delaySeconds != null && delaySeconds > 60;
        this.isSeverelyDelayed = delaySeconds != null && delaySeconds > 300;
        this.isCancelled = cancelled != null && cancelled;
    }

    // Getters and Setters
    public String getStationCode() { return stationCode; }
    public void setStationCode(String stationCode) { this.stationCode = stationCode; }

    public String getStationName() { return stationName; }
    public void setStationName(String stationName) { this.stationName = stationName; }

    public String getStationCity() { return stationCity; }
    public void setStationCity(String stationCity) { this.stationCity = stationCity; }

    public String getTrainCategory() { return trainCategory; }
    public void setTrainCategory(String trainCategory) { this.trainCategory = trainCategory; }

    public String getTrainNumber() { return trainNumber; }
    public void setTrainNumber(String trainNumber) { this.trainNumber = trainNumber; }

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

    public Long getProcessingTimestamp() { return processingTimestamp; }
    public void setProcessingTimestamp(Long processingTimestamp) { this.processingTimestamp = processingTimestamp; }

    public Boolean getIsDelayed() { return isDelayed; }
    public void setIsDelayed(Boolean isDelayed) { this.isDelayed = isDelayed; }

    public Boolean getIsSeverelyDelayed() { return isSeverelyDelayed; }
    public void setIsSeverelyDelayed(Boolean isSeverelyDelayed) { this.isSeverelyDelayed = isSeverelyDelayed; }

    public Boolean getIsCancelled() { return isCancelled; }
    public void setIsCancelled(Boolean isCancelled) { this.isCancelled = isCancelled; }
}