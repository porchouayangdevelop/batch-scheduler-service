package com.cbs.scheduler_batch_eod.models;


import lombok.*;

import java.io.Reader;

@AllArgsConstructor
@NoArgsConstructor
@Setter
@Getter
@Builder
@ToString
@EqualsAndHashCode
public class Job {
  private String batName;
  private String batNum;
  private String jobName;
  private String groupName;
  private String type;
  private String groupAgent = " ";
  private String externJob = " ";
  private String scheduleTime = " ";
  private String partitionFile = "";
  private String dynPartFlag = "N";
  private String command = " ";
  private String followUpJobs = " ";
  private int deeps = 0;
  private String inSchedule = "N";
  private String master = " ";
  private String agent = " ";
  private String status = "  ";
  private String statusInXml = "";
  private int totalPartNum = 0;
  private int pid = 0;
  private String startTime = " ";
  private String endTime = " ";
  private int concurrency = 0;
  private int concurrencyLimit = 0;
  private String errorMsg = "";
  private String specialDate = "";
  private String event = "";

}
