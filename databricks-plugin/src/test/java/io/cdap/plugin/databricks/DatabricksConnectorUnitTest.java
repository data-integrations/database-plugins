/*
 * Copyright © 2026 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.plugin.databricks;

import io.cdap.cdap.api.plugin.PluginProperties;
import io.cdap.cdap.etl.api.PipelineConfigurer;
import io.cdap.cdap.etl.api.StageConfigurer;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import io.cdap.plugin.common.db.DBConnectorPath;
import io.cdap.plugin.db.ConnectionConfig;
import io.cdap.plugin.db.NoOpCommitConnection;
import io.cdap.plugin.db.connector.DBSpecificPath;
import io.cdap.plugin.util.DBUtils;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.SQLException;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Unit tests for {@link DatabricksConnector}
 */
public class DatabricksConnectorUnitTest {

  private static final DatabricksConnector CONNECTOR = new DatabricksConnector(new DatabricksConnectorConfig(
    "token", "password", "jdbc", "", "dbc-xxx.cloud.databricks.com",
    "sql/1.0/warehouses/xxx", "main", 443));

  @Test
  public void testGetTableName() {
    Assert.assertEquals("`main`.`default`.`my_table`",
                        CONNECTOR.getTableName("main", "default", "my_table"));
    Assert.assertEquals("`main`.`my_table`",
                        CONNECTOR.getTableName("main", null, "my_table"));
    Assert.assertEquals("`default`.`my_table`",
                        CONNECTOR.getTableName(null, "default", "my_table"));
    Assert.assertEquals("`my_table`",
                        CONNECTOR.getTableName(null, null, "my_table"));
    Assert.assertThrows(IllegalArgumentException.class,
                        () -> CONNECTOR.getTableName("main", "default", null));
  }

  @Test
  public void testGetTableNameEscapesBackticks() {
    Assert.assertEquals("`main`.`default`.`t``; DELETE FROM x; --`",
                        CONNECTOR.getTableName("main", "default", "t`; DELETE FROM x; --"));
    Assert.assertEquals("`my``cat`.`my``schema`.`my``table`",
                        CONNECTOR.getTableName("my`cat", "my`schema", "my`table"));
    Assert.assertEquals("`my``schema`.`my``table`",
                        CONNECTOR.getTableName(null, "my`schema", "my`table"));
  }

  @Test
  public void testGetStratifiedQueryEscapesStrata() {
    String query = CONNECTOR.getStratifiedQuery("`main`.`default`.`my_table`", 10, "id`; DROP TABLE t; --", "s1");
    Assert.assertTrue(query, query.contains("ORDER BY `id``; DROP TABLE t; --`, RAND()"));
    Assert.assertTrue(query, query.contains("ORDER BY `id``; DROP TABLE t; --`\n"));
  }

  @Test
  public void testGetRandomQuery() {
    Assert.assertEquals("SELECT * FROM `main`.`default`.`my_table`\n" +
                          "WHERE rand() < 10.0 / GREATEST(1, (SELECT COUNT(*) FROM `main`.`default`.`my_table`))",
                        CONNECTOR.getRandomQuery("`main`.`default`.`my_table`", 10));
  }

  @Test
  public void testGetStratifiedQuery() {
    Assert.assertEquals("WITH t_s1 AS (\n" +
                          "    SELECT *,\n" +
                          "    ROW_NUMBER() OVER (ORDER BY `id`, RAND()) AS sqn_s1,\n" +
                          "    COUNT(*) OVER () AS c_s1\n" +
                          "    FROM `main`.`default`.`my_table`\n" +
                          "  )\n" +
                          "SELECT * FROM t_s1\n" +
                          "WHERE MOD(sqn_s1, GREATEST(1, CAST(c_s1 / 10 AS BIGINT))) = 1\n" +
                          "ORDER BY `id`\n" +
                          "LIMIT 10",
                        CONNECTOR.getStratifiedQuery("`main`.`default`.`my_table`", 10, "id", "s1"));
  }

  @Test
  public void testGetDBRecordType() {
    Assert.assertEquals("class io.cdap.plugin.databricks.DatabricksDBRecord",
                        CONNECTOR.getDBRecordType().toString());
  }

  @Test
  public void testConnectionString() {
    DatabricksConnectorConfig config = new DatabricksConnectorConfig(
      "token", "secret", "jdbc", "", "dbc-xxx.cloud.databricks.com",
      "sql/1.0/warehouses/xxx", "main", 443);
    Assert.assertEquals(
      "jdbc:databricks://dbc-xxx.cloud.databricks.com:443;ConnCatalog=main;HttpPath=sql/1.0/warehouses/xxx;",
      config.getConnectionString());

    DatabricksConnectorConfig configNoDb = new DatabricksConnectorConfig(
      "token", "secret", "jdbc", "", "dbc-xxx.cloud.databricks.com",
      "sql/1.0/warehouses/xxx", null, 443);
    Assert.assertEquals(
      "jdbc:databricks://dbc-xxx.cloud.databricks.com:443;HttpPath=sql/1.0/warehouses/xxx;",
      configNoDb.getConnectionString());
  }

  @Test
  public void testTransactionIsolationLevel() {
    Assert.assertEquals("TRANSACTION_REPEATABLE_READ", CONNECTOR.getTransactionIsolationLevel());

    DatabricksConnector customConnector = new DatabricksConnector(new DatabricksConnectorConfig(
      "token", "password", "jdbc", "", "dbc-xxx.cloud.databricks.com",
      "sql/1.0/warehouses/xxx", "main", 443, "TRANSACTION_READ_UNCOMMITTED"));
    Assert.assertEquals("TRANSACTION_READ_UNCOMMITTED", customConnector.getTransactionIsolationLevel());
  }

  @Test
  public void getConnection_invalidIsolationLevel_throwsWithoutOpeningConnection() {
    DatabricksConnectorConfig config = new DatabricksConnectorConfig(
      "token", "password", "jdbc", "", "dbc-xxx.cloud.databricks.com",
      "sql/1.0/warehouses/xxx", "main", 443, "INVALID_LEVEL");
    AtomicBoolean connectionOpened = new AtomicBoolean(false);
    DatabricksConnector connector = new DatabricksConnector(config) {
      @Override
      protected Connection getConnection(String connectionString, Properties connectionArguments) {
        connectionOpened.set(true);
        return Mockito.mock(Connection.class);
      }
    };

    Assert.assertThrows(IllegalArgumentException.class, connector::getConnection);

    Assert.assertFalse(connectionOpened.get());
  }

  @Test
  public void getConnectionWithPath_invalidIsolationLevel_throwsWithoutOpeningConnection() throws IOException {
    DatabricksConnectorConfig config = new DatabricksConnectorConfig(
      "token", "password", "jdbc", "", "dbc-xxx.cloud.databricks.com",
      "sql/1.0/warehouses/xxx", "main", 443, "INVALID_LEVEL");
    AtomicBoolean connectionOpened = new AtomicBoolean(false);
    DatabricksConnector connector = new DatabricksConnector(config) {
      @Override
      protected Connection getConnection(String connectionString, Properties connectionArguments) {
        connectionOpened.set(true);
        return Mockito.mock(Connection.class);
      }
    };
    DBConnectorPath path = DBSpecificPath.of("/main/default/my_table", true);

    Assert.assertThrows(IllegalArgumentException.class, () -> connector.getConnection(path));

    Assert.assertFalse(connectionOpened.get());
  }

  @Test
  public void getConnection_setTransactionIsolationFails_closesConnectionAndThrows() throws SQLException {
    DatabricksConnectorConfig config = new DatabricksConnectorConfig(
      "token", "password", "jdbc", "", "dbc-xxx.cloud.databricks.com",
      "sql/1.0/warehouses/xxx", "main", 443, "TRANSACTION_READ_UNCOMMITTED");
    Connection mockConnection = Mockito.mock(Connection.class);
    SQLException sqlException = new SQLException("Unsupported isolation level");
    SQLException closeException = new SQLException("Close failed");
    Mockito.doThrow(sqlException).when(mockConnection)
      .setTransactionIsolation(Connection.TRANSACTION_READ_UNCOMMITTED);
    Mockito.doThrow(closeException).when(mockConnection).close();
    DatabricksConnector connector = new DatabricksConnector(config) {
      @Override
      protected Connection getConnection(String connectionString, Properties connectionArguments) {
        return mockConnection;
      }
    };

    IllegalArgumentException thrown = Assert.assertThrows(IllegalArgumentException.class, connector::getConnection);

    Assert.assertSame(sqlException, thrown.getCause());
    Assert.assertTrue(thrown.getMessage(), thrown.getMessage().contains("TRANSACTION_READ_UNCOMMITTED"));
    Assert.assertTrue(thrown.getMessage(), thrown.getMessage().contains("Unsupported isolation level"));
    Assert.assertArrayEquals(new Throwable[]{closeException}, sqlException.getSuppressed());
    Mockito.verify(mockConnection).close();
  }

  @Test
  public void getConnection_validIsolationLevel_setsIsolationLevelAndWrapsConnection() throws SQLException {
    DatabricksConnectorConfig config = new DatabricksConnectorConfig(
      "token", "password", "jdbc", "", "dbc-xxx.cloud.databricks.com",
      "sql/1.0/warehouses/xxx", "main", 443);
    Connection mockConnection = Mockito.mock(Connection.class);
    DatabricksConnector connector = new DatabricksConnector(config) {
      @Override
      protected Connection getConnection(String connectionString, Properties connectionArguments) {
        return mockConnection;
      }
    };

    Connection result = connector.getConnection();

    Assert.assertTrue(result instanceof NoOpCommitConnection);
    Mockito.verify(mockConnection).setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
    Mockito.verify(mockConnection, Mockito.never()).close();
  }

  @Test
  public void getConnection_connectionFailure_redactsSensitiveArguments() {
    Properties args = new Properties();
    args.setProperty("user", "token");
    args.setProperty("AuthMech", "11");
    args.setProperty("Auth_Flow", "0");
    args.setProperty("password", "secret-password");
    args.setProperty("PWD", "dapi-pat-secret");
    args.setProperty("Auth_AccessToken", "eyJ-oauth-access-token");
    args.setProperty("OAuthRefreshToken", "oauth-refresh-secret");
    args.setProperty("OAuth2Secret", "oauth-client-secret");
    args.setProperty("ProxyPWD", "proxy-secret");
    args.setProperty("JWT_Pass_Phrase", "jwt-passphrase-secret");
    args.setProperty("http.header.Authorization", "Bearer bearer-secret");
    args.setProperty("http.header.Cookie", "sid=cookie-secret");
    args.setProperty("HTTP.HEADER.X-Session-Id", "session-secret");

    IllegalArgumentException thrown = Assert.assertThrows(
      IllegalArgumentException.class,
      () -> CONNECTOR.getConnection("jdbc:nonexistent://localhost:443", args));

    String message = thrown.getMessage();
    Assert.assertTrue(message, message.contains("user=token"));
    Assert.assertTrue(message, message.contains("AuthMech=11"));
    Assert.assertTrue(message, message.contains("Auth_Flow=0"));
    Assert.assertFalse(message, message.contains("secret-password"));
    Assert.assertFalse(message, message.contains("dapi-pat-secret"));
    Assert.assertFalse(message, message.contains("eyJ-oauth-access-token"));
    Assert.assertFalse(message, message.contains("oauth-refresh-secret"));
    Assert.assertFalse(message, message.contains("oauth-client-secret"));
    Assert.assertFalse(message, message.contains("proxy-secret"));
    Assert.assertFalse(message, message.contains("jwt-passphrase-secret"));
    Assert.assertFalse(message, message.contains("bearer-secret"));
    Assert.assertFalse(message, message.contains("cookie-secret"));
    Assert.assertFalse(message, message.contains("session-secret"));
    Assert.assertEquals("dapi-pat-secret", args.getProperty("PWD"));
  }

  @Test
  public void getConnection_connectionFailure_redactsSensitiveConnectionStringParams() {
    String url = "jdbc:nonexistent://localhost:443;ConnCatalog=main;HttpPath=sql/1.0/warehouses/test;"
      + "PWD=dapi-url-secret;OAuth2Secret=abc=def==;http.header.Cookie=sid=url-cookie;AuthMech=11;";

    IllegalArgumentException thrown = Assert.assertThrows(
      IllegalArgumentException.class,
      () -> CONNECTOR.getConnection(url, new Properties()));

    String message = thrown.getMessage();
    Assert.assertTrue(message, message.contains(
      "via connection string: jdbc:nonexistent://localhost:443;ConnCatalog=main;"
        + "HttpPath=sql/1.0/warehouses/test;AuthMech=11; and arguments: {}."));
    Assert.assertFalse(message, message.contains("dapi-url-secret"));
    Assert.assertFalse(message, message.contains("abc=def=="));
    Assert.assertFalse(message, message.contains("url-cookie"));
  }

  @Test
  public void getConnection_nullConnectionArguments_throwsIllegalArgumentException() {
    IllegalArgumentException thrown = Assert.assertThrows(
      IllegalArgumentException.class,
      () -> CONNECTOR.getConnection("jdbc:nonexistent://localhost:443", null));

    Assert.assertTrue(thrown.getMessage(), thrown.getMessage().contains("and arguments: {}."));
  }

  @Test
  public void getUser_emptyUserWithPassword_returnsToken() {
    DatabricksConnectorConfig config = new DatabricksConnectorConfig(
      "", "dapi-token", "jdbc", "", "dbc-xxx.cloud.databricks.com",
      "sql/1.0/warehouses/xxx", "main", 443);

    Properties props = config.getConnectionArgumentsProperties();

    Assert.assertEquals("token", config.getUser());
    Assert.assertEquals("token", props.getProperty("user"));
    Assert.assertEquals("dapi-token", props.getProperty("password"));
  }

  @Test
  public void getUser_blankUserWithPassword_returnsToken() {
    DatabricksConnectorConfig config = new DatabricksConnectorConfig(
      "   ", "dapi-token", "jdbc", "", "dbc-xxx.cloud.databricks.com",
      "sql/1.0/warehouses/xxx", "main", 443);

    Assert.assertEquals("token", config.getUser());
  }

  @Test
  public void getConnectionArgumentsProperties_emptyCredentials_preservesTokenFromArguments() {
    DatabricksConnectorConfig config = new DatabricksConnectorConfig(
      "", "", "jdbc", "user=token;password=dapi-from-args", "dbc-xxx.cloud.databricks.com",
      "sql/1.0/warehouses/xxx", "main", 443);

    Properties props = config.getConnectionArgumentsProperties();

    Assert.assertNull(config.getUser());
    Assert.assertNull(config.getPassword());
    Assert.assertEquals("token", props.getProperty("user"));
    Assert.assertEquals("dapi-from-args", props.getProperty("password"));
  }

  @Test
  public void getConnectionArgumentsProperties_emptyCredentialsWithOAuth_omitsUserAndPassword() {
    DatabricksConnectorConfig config = new DatabricksConnectorConfig(
      "", "", "jdbc", "AuthMech=11;Auth_Flow=0;Auth_AccessToken=eyJ-token", "dbc-xxx.cloud.databricks.com",
      "sql/1.0/warehouses/xxx", "main", 443);

    Properties props = config.getConnectionArgumentsProperties();

    Assert.assertFalse(props.containsKey("user"));
    Assert.assertFalse(props.containsKey("password"));
    Assert.assertEquals("eyJ-token", props.getProperty("Auth_AccessToken"));
  }

  @Test
  public void validateJDBCPluginPipeline_emptyAndBlankCredentials_succeeds() {
    for (String user : new String[]{"", "   "}) {
      DatabricksConnectorConfig config = new DatabricksConnectorConfig(
        user, "", "jdbc", "AuthMech=11;Auth_Flow=0;Auth_AccessToken=eyJ-token",
        "dbc-xxx.cloud.databricks.com", "sql/1.0/warehouses/xxx", "main", 443);
      Assert.assertNull(config.getUser());
      Assert.assertNull(config.getPassword());

      MockFailureCollector collector = new MockFailureCollector();
      StageConfigurer stageConfigurer = Mockito.mock(StageConfigurer.class);
      PipelineConfigurer pipelineConfigurer = Mockito.mock(PipelineConfigurer.class);
      Mockito.when(stageConfigurer.getFailureCollector()).thenReturn(collector);
      Mockito.when(pipelineConfigurer.getStageConfigurer()).thenReturn(stageConfigurer);
      Mockito.<Class<? extends Driver>>when(pipelineConfigurer.usePluginClass(
        Mockito.eq(ConnectionConfig.JDBC_PLUGIN_TYPE), Mockito.eq("jdbc"), Mockito.eq("jdbcId"),
        Mockito.any(PluginProperties.class))).thenReturn(Driver.class);

      DatabricksSource.DatabricksSourceConfig sourceConfig =
        new DatabricksSource.DatabricksSourceConfig(false, config);
      DBUtils.validateJDBCPluginPipeline(pipelineConfigurer, sourceConfig, "jdbcId");

      Assert.assertTrue(collector.getValidationFailures().isEmpty());
    }
  }

}
