package com.cbs.scheduler_batch_eod.models;


import lombok.*;

@AllArgsConstructor
@NoArgsConstructor
@Builder
@Setter
@Getter
@ToString
public class SchedulerData {

  private String module;
  private String batNum;
  private String batDate;
  private String startTime;
  private String endTime;
  private String usageTime;
  private String Status;

}
