package com.cbs.scheduler_batch_eod.repository;

import com.cbs.scheduler_batch_eod.models.BatchData;
import lombok.AllArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Repository;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

@Slf4j
@Repository
@AllArgsConstructor
public class BatRepository {

  private final DataSource dataSource;

  public List<BatchData> getBatches() {
    List<BatchData> listArr = new ArrayList<>();

    try (Connection connection = dataSource.getConnection();
         PreparedStatement ps = connection.prepareStatement("select case a.batname\n" +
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
             "where a.batnum like concat('%', '20260112', '%')\n" +
             "  and a.batname not like '%ATP%'\n" +
             "group by a.batnum, a.batname\n" +
             "order by a.batnum, usage_time desc;");
         ResultSet rs = ps.executeQuery()
    ) {
      while (rs.next()) {
        BatchData data = new BatchData();
        data.setModule(rs.getString("module"));
        data.setBatNum(rs.getString("bat_num"));
        data.setBatDate(rs.getString("batch_date"));
        data.setStartTime(rs.getString("start_time"));
        data.setEndTime(rs.getString("end_time"));
        data.setUsageTime(rs.getString("usage_time"));
        data.setStatus(rs.getString("status"));

        listArr.add(data);

      }

      return listArr;
    } catch (SQLException ex) {
      log.error(ex.getMessage());
    }
    return listArr;
  }


}
