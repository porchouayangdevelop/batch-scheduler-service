package com.cbs.scheduler_batch_eod.repository;

import com.cbs.scheduler_batch_eod.models.Job;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Repository;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;

@Repository
@Slf4j

public class JobRepository {

  private final DataSource dataSource;
  LocalDateTime dateTime = LocalDateTime.now();
  DateTimeFormatter df = DateTimeFormatter.ofPattern("yyyyMMdd");

  public JobRepository(DataSource dataSource) {
    this.dataSource = dataSource;
  }


  public List<Job> getJobs() {
    List<Job> list = new ArrayList<>();

    try {
      Connection connection = dataSource.getConnection();
      PreparedStatement ps = connection.prepareStatement("select *from job where BatNum like concat(?,'%')");

      ps.setString(1, "20260112");

      ResultSet rs = ps.executeQuery();

      while (rs.next()) {
        Job job = new Job();
        job.setBatName(rs.getString("BatName"));
        job.setBatNum(rs.getString("BatNum"));
        job.setJobName(rs.getString("JobName"));
        job.setGroupName(rs.getString("GroupName"));
        job.setType(rs.getString("Type"));
        job.setGroupAgent(rs.getString("GroupAgent"));
        job.setExternJob(rs.getString("ExternJob"));
        job.setScheduleTime(rs.getString("ScheduleTime"));
        job.setPartitionFile(rs.getString("PartitionFile"));
        job.setDynPartFlag(rs.getString("DynPartFlag"));
        job.setCommand(rs.getString("Command"));
        job.setFollowUpJobs(rs.getString("FollowUpJobs"));
        job.setDeeps(rs.getInt("deeps"));
        job.setInSchedule(rs.getString("InSchedule"));
        job.setMaster(rs.getString("Master"));
        job.setAgent(rs.getString("Agent"));
        job.setStatus(rs.getString("Status"));
        job.setStatusInXml(rs.getString("StatusInXml"));
        job.setTotalPartNum(rs.getInt("totalPartNum"));
        job.setPid(rs.getInt("pid"));
        job.setStartTime(rs.getString("StartTime"));
        job.setEndTime(rs.getString("EndTime"));
        job.setConcurrency(rs.getInt("Concurrency"));
        job.setConcurrencyLimit(rs.getInt("ConcurrencyLimit"));
        job.setErrorMsg(rs.getString("ErrorMsg"));
        job.setSpecialDate(rs.getString("SpecialDate"));
        job.setEvent(rs.getString("Event"));

        list.add(job);
      }
      return list;
    } catch (SQLException ex) {
      log.error("Error: {}", ex.getMessage());
      return new ArrayList<>();
    }
  }

}
