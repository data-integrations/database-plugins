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

import io.cdap.cdap.api.annotation.Category;
import io.cdap.cdap.api.annotation.Description;
import io.cdap.cdap.api.annotation.Name;
import io.cdap.cdap.api.annotation.Plugin;
import io.cdap.cdap.api.data.format.StructuredRecord;
import io.cdap.cdap.etl.api.batch.BatchSource;
import io.cdap.cdap.etl.api.connector.Connector;
import io.cdap.cdap.etl.api.connector.ConnectorSpec;
import io.cdap.cdap.etl.api.connector.ConnectorSpecRequest;
import io.cdap.cdap.etl.api.connector.PluginSpec;
import io.cdap.cdap.etl.api.connector.SampleType;
import io.cdap.plugin.common.Constants;
import io.cdap.plugin.common.ReferenceNames;
import io.cdap.plugin.common.db.DBConnectorPath;
import io.cdap.plugin.common.util.ExceptionUtils;
import io.cdap.plugin.db.NoOpCommitConnection;
import io.cdap.plugin.db.SchemaReader;
import io.cdap.plugin.db.TransactionIsolationLevel;
import io.cdap.plugin.db.connector.AbstractDBSpecificConnector;
import io.cdap.plugin.db.connector.DBSpecificPath;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.lib.db.DBWritable;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;

/**
 * Databricks Database Connector that connects to Databricks database via JDBC.
 */
@Plugin(type = Connector.PLUGIN_TYPE)
@Name(DatabricksConstants.PLUGIN_NAME)
@Description("Connection to access data in Databricks using JDBC.")
@Category("Database")
public class DatabricksConnector extends AbstractDBSpecificConnector<DatabricksDBRecord> {
  public static final String NAME = DatabricksConstants.PLUGIN_NAME;
  private static final Set<String> SENSITIVE_ARG_SUBSTRINGS = Collections.unmodifiableSet(new HashSet<>(Arrays.asList(
    "password", "pwd", "passphrase", "secret", "token", "credential", "authorization", "apikey", "privatekey"
  )));

  private final DatabricksConnectorConfig config;

  public DatabricksConnector(DatabricksConnectorConfig config) {
    super(config);
    this.config = config;
  }

  @Override
  protected DBConnectorPath getDBConnectorPath(String path) throws IOException {
    return DBSpecificPath.of(path, supportSchema());
  }

  @Override
  protected Connection getConnection(DBConnectorPath path) {
    String isolationLevelName = getTransactionIsolationLevel();
    int isolationLevel = TransactionIsolationLevel.getLevel(isolationLevelName);
    return configureConnection(super.getConnection(path), isolationLevelName, isolationLevel);
  }

  @Override
  protected Connection getConnection() {
    String isolationLevelName = getTransactionIsolationLevel();
    int isolationLevel = TransactionIsolationLevel.getLevel(isolationLevelName);
    return configureConnection(super.getConnection(), isolationLevelName, isolationLevel);
  }

  @Override
  protected Connection getConnection(String connectionString, @Nullable Properties connectionArguments) {
    Properties args = connectionArguments == null ? new Properties() : connectionArguments;
    try {
      return DriverManager.getConnection(connectionString, args);
    } catch (SQLException e) {
      String sanitizedConnectionString = sanitizeConnectionString(connectionString);
      Properties sanitizedArgs = sanitizeConnectionArguments(args);
      String rootCause = ExceptionUtils.getRootCauseMessage(e);
      if (rootCause != null && connectionString != null && !connectionString.equals(sanitizedConnectionString)) {
        rootCause = rootCause.replace(connectionString, sanitizedConnectionString);
      }
      throw new IllegalArgumentException(
        String.format("Failed to create connection to database via connection string: %s and arguments: %s. Error: %s.",
                      sanitizedConnectionString, sanitizedArgs, rootCause), e);
    }
  }

  private Connection configureConnection(Connection connection, String isolationLevelName, int isolationLevel) {
    try {
      connection.setTransactionIsolation(isolationLevel);
    } catch (SQLException e) {
      try {
        connection.close();
      } catch (SQLException closeException) {
        e.addSuppressed(closeException);
      }
      throw new IllegalArgumentException(
        String.format("Failed to set transaction isolation level to '%s'. Error: %s.",
                      isolationLevelName, ExceptionUtils.getRootCauseMessage(e)), e);
    }
    return new NoOpCommitConnection(connection);
  }

  private static Properties sanitizeConnectionArguments(Properties connectionArguments) {
    Properties sanitized = new Properties();
    for (String key : connectionArguments.stringPropertyNames()) {
      if (!isSensitiveArgument(key)) {
        sanitized.setProperty(key, connectionArguments.getProperty(key));
      }
    }
    return sanitized;
  }

  @Nullable
  private static String sanitizeConnectionString(@Nullable String connectionString) {
    if (connectionString == null || connectionString.indexOf(';') < 0) {
      return connectionString;
    }
    String[] parts = connectionString.split(";", -1);
    StringBuilder sanitized = new StringBuilder(parts[0]);
    for (int i = 1; i < parts.length; i++) {
      String part = parts[i];
      int eqIndex = part.indexOf('=');
      if (eqIndex > 0 && isSensitiveArgument(part.substring(0, eqIndex))) {
        continue;
      }
      sanitized.append(';').append(part);
    }
    return sanitized.toString();
  }

  private static boolean isSensitiveArgument(String key) {
    String lower = key.trim().toLowerCase(Locale.ROOT);
    if (lower.startsWith("http.header.")) {
      return true;
    }
    String normalized = lower.replace("_", "").replace("-", "");
    for (String sensitive : SENSITIVE_ARG_SUBSTRINGS) {
      if (normalized.contains(sensitive)) {
        return true;
      }
    }
    return false;
  }

  @Override
  public boolean supportSchema() {
    return true;
  }

  @Override
  protected Class<? extends DBWritable> getDBRecordType() {
    return DatabricksDBRecord.class;
  }

  @Override
  public StructuredRecord transform(LongWritable longWritable, DatabricksDBRecord record) {
    return record.getRecord();
  }

  @Override
  protected SchemaReader getSchemaReader(String sessionID) {
    return new DatabricksSchemaReader(sessionID);
  }

  @Override
  protected String getTableName(@Nullable String database, @Nullable String schema, String table) {
    if (table == null) {
      throw new IllegalArgumentException("Table name must not be null.");
    }
    return Stream.of(database, schema, table)
      .filter(Objects::nonNull)
      .map(part -> quoteIdentifier(part, '`'))
      .collect(Collectors.joining("."));
  }

  @Override
  protected String getRandomQuery(String tableName, int limit) {
    return String.format("SELECT * FROM %s\n" +
                           "WHERE rand() < %d.0 / GREATEST(1, (SELECT COUNT(*) FROM %s))",
                         tableName, limit, tableName);
  }

  @Override
  protected String getStratifiedQuery(String tableName, int limit, String strata, String sessionID) {
    String strataColumn = quoteIdentifier(strata, '`');
    return String.format("WITH t_%s AS (\n" +
        "    SELECT *,\n" +
        "    ROW_NUMBER() OVER (ORDER BY %s, RAND()) AS sqn_%s,\n" +
        "    COUNT(*) OVER () AS c_%s\n" +
        "    FROM %s\n" +
        "  )\n" +
        "SELECT * FROM t_%s\n" +
        "WHERE MOD(sqn_%s, GREATEST(1, CAST(c_%s / %d AS BIGINT))) = 1\n" +
        "ORDER BY %s\n" +
        "LIMIT %d",
      sessionID, strataColumn, sessionID, sessionID, tableName, sessionID, sessionID, sessionID,
      limit, strataColumn, limit);
  }

  @Override
  protected void setConnectorSpec(ConnectorSpecRequest request, DBConnectorPath path,
                                  ConnectorSpec.Builder builder) {
    Map<String, String> sourceProperties = new HashMap<>();
    setConnectionProperties(sourceProperties, request);
    sourceProperties.put(DatabricksSource.DatabricksSourceConfig.NUM_SPLITS, "1");
    sourceProperties.put(DatabricksSource.DatabricksSourceConfig.FETCH_SIZE,
                         DatabricksSource.DatabricksSourceConfig.DEFAULT_FETCH_SIZE);
    String schema = path.getSchema();
    String table = path.getTable();
    if (table != null) {
      sourceProperties.put(DatabricksSource.DatabricksSourceConfig.IMPORT_QUERY,
                           getTableQuery(path.getDatabase(), schema, table));
      sourceProperties.put(Constants.Reference.REFERENCE_NAME, ReferenceNames.cleanseReferenceName(table));
    }
    builder
      .addRelatedPlugin(new PluginSpec(DatabricksConstants.PLUGIN_NAME,
                                       BatchSource.PLUGIN_TYPE, sourceProperties))
      .addSupportedSampleType(SampleType.RANDOM)
      .addSupportedSampleType(SampleType.STRATIFIED);
  }

  @Override
  protected boolean isAutoCommitEnabled() {
    return true;
  }

  @Override
  protected String getTransactionIsolationLevel() {
    return config.getTransactionIsolationLevel();
  }
}
