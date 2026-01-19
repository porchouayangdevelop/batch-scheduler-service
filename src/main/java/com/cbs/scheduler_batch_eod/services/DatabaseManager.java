package com.cbs.scheduler_batch_eod.services;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

@Service
@Slf4j
public class DatabaseManager {

  @Autowired
  @Qualifier("primaryDataSource")
  private DataSource primaryDataSource;

  @Autowired
  @Qualifier("secondaryDataSource")
  private DataSource secondaryDataSource;


  public Connection getPrimaryConnection() throws SQLException {
    log.info("Getting connection from PRIMARY database");
    return primaryDataSource.getConnection();
  }

  public Connection getSecondaryConnection() throws SQLException {
    log.info("Getting connection from SECONDARY database");
    return secondaryDataSource.getConnection();
  }

  public Connection getConnection(String dataSourceName) throws SQLException {
    if ("secondary".equalsIgnoreCase(dataSourceName)) {
      return getSecondaryConnection();
    }
    return getPrimaryConnection();
  }

  public void closeConnection(Connection connection) {
    if (connection != null) {
      try {
        connection.close();
        log.info("Connection closed");
      } catch (SQLException ex) {
        log.error("Error closing connection: {}", ex.getMessage());
      }
    }
  }

  public void closeResource(Connection connection, PreparedStatement stmt, ResultSet rs) {
    try {
      if (rs != null) rs.close();
      if (stmt != null) stmt.close();
      if (connection != null) connection.close();
    } catch (SQLException ex) {
      log.error("Error closing resource: {}", ex.getMessage());
    }
  }
}
