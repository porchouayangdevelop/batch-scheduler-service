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
public class BatchDataService {

  @Autowired
  private DatabaseManager dbManager;

  public List<Map<String,Object>> getEodBatchData(String batchDate) throws SQLException {
    List<Map<String,Object>> results = new ArrayList<>();

    Connection conn = dbManager.getPrimaryConnection();
    PreparedStatement stmt = null;
    ResultSet rs = null;

    try {
      stmt = conn.prepareStatement("select case a.batname\n" +
          "         when 'apb_core' then 'Core'\n" +
          "         when 'apb_aml' then 'Aml'\n" +
          "         when 'apb_stp' then 'Stp'\n" +
          "         when 'apb_report' then 'Report'\n" +
          "         end                             as module,\n" +
          "       a.batnum                          as bat_num,\n" +
          "       date_format(a.batnum, '%d-%m-%Y') as batch_date,\n" +
          "       date_format(a.batnum, '%r')       as start_time,\n" +
          "       date_format(a.endtime, '%r')      as end_time,\n" +
          "       timediff(a.endtime, a.batnum)     as usage_time, -- FIXED: Calculate before formatting\n" +
          "       case a.status\n" +
          "         when 'STOPPED' then 'success'\n" +
          "         end                             as status\n" +
          "from batch a\n" +
          "where a.batnum like concat('%', ?, '%')\n" +
          "  and a.batname not like '%ATP%'\n" +
          "group by a.batnum, a.batname\n" +
          "order by a.batnum, usage_time desc;");
      stmt.setString(1,batchDate);
      rs = stmt.executeQuery();

      ExtractDuplicateMap(results, rs);
      return results;
    }catch (SQLException ex){
      log.error("Error get batch data: {}",ex.getMessage());
    }finally {
      dbManager.closeResource(conn,stmt,rs);
    }
    return results;
  }

  static void ExtractDuplicateMap(List<Map<String, Object>> results, ResultSet rs) throws SQLException {
    while (rs.next()){
      Map<String,Object> row = new HashMap<>();
      row.put("module",rs.getString("module"));
      row.put("bat_num",rs.getString("bat_num"));
      row.put("batch_date",rs.getString("batch_date"));
      row.put("start_time",rs.getString("start_time"));
      row.put("end_time",rs.getString("end_time"));
      row.put("usage_time",rs.getString("usage_time"));
      row.put("status",rs.getString("status"));
      results.add(row);
    }
  }
}
