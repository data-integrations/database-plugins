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

import org.junit.Assert;
import org.junit.Test;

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

}
