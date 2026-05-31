package com.example.notification_service.model;

public interface InboxEntity {

    String getKey();
    String getValue();
    String getTopic();
    boolean isProcessed();
    void setProcessed(boolean processed);
    int getAttempt();
    void setAttempt(int attempt);
}
