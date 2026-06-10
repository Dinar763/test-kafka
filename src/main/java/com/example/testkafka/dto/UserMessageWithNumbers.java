package com.example.testkafka.dto;

import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.AllArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class UserMessageWithNumbers {
    private String userId;
    private long timestamp;
    private String action;
    private String originalUserId;
}
