package com.cbs.scheduler_batch_eod.services;


import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Service
@Slf4j
public class StoreService {

  @Autowired
  private DatabaseManager databaseManager;

  public void storeToDatabase(Map<String, Object> data) {
    Connection conn = null;
    PreparedStatement stmt = null;

    try {
      conn = databaseManager.getSecondaryConnection();
      stmt = conn.prepareStatement("");
      stmt.setString(1, (String) data.get("module"));
      stmt.setString(2, (String) data.get("bat_num"));
      stmt.setString(3, (String) data.get("batch_date"));
      stmt.setString(4, (String) data.get("start_time"));
      stmt.setString(5, (String) data.get("end_time"));
      stmt.setString(6, (String) data.get("usage_time"));
      stmt.setString(7, (String) data.get("status"));
//      stmt.setString(8, (String) data.get(""));

      int rowsAffected = stmt.executeUpdate();
      log.info("Save {} row(s)", rowsAffected);
    } catch (SQLException e) {
      log.error("Error store to database : {}", e.getMessage());
    } finally {
      databaseManager.closeResource(conn, stmt, null);
    }
  }

  // getAlls
  public List<Map<String, Object>> getAllFromStore() {
    List<Map<String, Object>> results = new ArrayList<>();
    Connection conn = null;
    PreparedStatement stmt = null;
    ResultSet rs = null;

    try {
      conn = databaseManager.getSecondaryConnection();
      stmt = conn.prepareStatement("");
      rs = stmt.executeQuery();


      BatchDataService.ExtractDuplicateMap(results, rs);
      log.info("Retrieved {} records", results.size());
    } catch (SQLException e) {
      log.error("Error querying: {}", e.getMessage());
    } finally {
      databaseManager.closeResource(conn, stmt, rs);
    }
    return results;
  }

  //get by batch_date|bat_num
  public Map<String, Object> getByBatNum(String batNum) {
    Map<String, Object> results = new HashMap<>();

    Connection con = null;
    PreparedStatement stmt = null;
    ResultSet rs = null;

    try {
      stmt = con.prepareStatement("");
      stmt.setString(1, batNum);

      rs = stmt.executeQuery();

      while (rs.next()) {
        results.put("module", rs.getString("module"));
        results.put("bat_num", rs.getString("bat_num"));
        results.put("batch_date", rs.getString("batch_date"));
        results.put("start_time", rs.getString("start_time"));
        results.put("end_time", rs.getString("end_time"));
        results.put("usage_time", rs.getString("usage_time"));
        results.put("status", rs.getString("status"));
      }
      return results;
    } catch (SQLException ex) {
      log.error("Error get batch by batNum|batDate: {}", ex.getMessage());
    } finally {
      databaseManager.closeResource(con, stmt, rs);
    }
    return results;
  }

}
