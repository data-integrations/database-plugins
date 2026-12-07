/*
 * Copyright © 2020 Cask Data, Inc.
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

package io.cdap.plugin.cloudsql.postgres;

import io.cdap.cdap.api.annotation.Description;
import io.cdap.cdap.api.annotation.Macro;
import io.cdap.cdap.api.annotation.Name;
import io.cdap.cdap.api.annotation.Plugin;
import io.cdap.cdap.etl.api.FailureCollector;
import io.cdap.cdap.etl.api.PipelineConfigurer;
import io.cdap.cdap.etl.api.action.Action;
import io.cdap.cdap.etl.api.action.ActionContext;
import io.cdap.plugin.db.ConnectionConfig;
import io.cdap.plugin.db.action.AbstractDBAction;
import io.cdap.plugin.db.action.QueryConfig;
import io.cdap.plugin.util.CloudSQLUtil;

import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * Action that runs a PostgreSQL command on a CloudSQL PostgreSQL instance.
 */
@Plugin(type = Action.PLUGIN_TYPE)
@Name(CloudSQLPostgreSQLConstants.PLUGIN_NAME)
@Description("Action that runs a PostgreSQL command on a CloudSQL PostgreSQL instance")
public class CloudSQLPostgreSQLAction extends AbstractDBAction {

  private final CloudSQLPostgreSQLActionConfig cloudsqlPostgresqlActionConfig;

  public CloudSQLPostgreSQLAction(CloudSQLPostgreSQLActionConfig cloudsqlPostgresqlActionConfig) {
    super(cloudsqlPostgresqlActionConfig, false);
    this.cloudsqlPostgresqlActionConfig = cloudsqlPostgresqlActionConfig;
  }
  
  @Override
  public void configurePipeline(PipelineConfigurer pipelineConfigurer) {
    FailureCollector failureCollector = pipelineConfigurer.getStageConfigurer().getFailureCollector();

    if (cloudsqlPostgresqlActionConfig.canConnect()) {
      CloudSQLUtil.checkConnectionName(
          failureCollector,
          cloudsqlPostgresqlActionConfig.instanceType,
          cloudsqlPostgresqlActionConfig.connectionName,
          CloudSQLUtil.CLOUDSQL_POSTGRESQL);
    }
    cloudsqlPostgresqlActionConfig.validateAuthentication(failureCollector);
    
    super.configurePipeline(pipelineConfigurer);
  }

  @Override
  public void run(ActionContext context) throws Exception {
    FailureCollector failureCollector = context.getFailureCollector();
    cloudsqlPostgresqlActionConfig.validateAuthentication(failureCollector);
    failureCollector.getOrThrowException();
    super.run(context);
  }

  /** CloudSQL PostgreSQL action config. */
  public static class CloudSQLPostgreSQLActionConfig extends QueryConfig {
    
    public CloudSQLPostgreSQLActionConfig() {
      this.instanceType = CloudSQLUtil.PUBLIC_INSTANCE;
    }
  
    @Name(CloudSQLUtil.CONNECTION_NAME)
    @Description(
        "The CloudSQL instance to connect to. For a public instance, the connection string should be in the format "
            + "<PROJECT_ID>:<REGION>:<INSTANCE_NAME> which can be found in the instance overview page. For a private "
            + "instance, enter the internal IP address of the Compute Engine VM cloudsql proxy is running on.")
    @Macro
    public String connectionName;

    @Name(ConnectionConfig.PORT)
    @Description("Database port number")
    @Macro
    @Nullable
    private Integer port;

    @Name(DATABASE)
    @Description("Database name to connect to")
    @Macro
    public String database;

    @Name(CloudSQLPostgreSQLConstants.CONNECTION_TIMEOUT)
    @Description(
        "The timeout value used for socket connect operations. If connecting to the server takes longer "
            + "than this value, the connection is broken. The timeout is specified in seconds and a value "
            + "of zero means that it is disabled")
    @Nullable
    public Integer connectionTimeout;

    @Name(CloudSQLUtil.INSTANCE_TYPE)
    @Description("Whether the CloudSQL instance to connect to is private or public.")
    @Nullable
    public String instanceType;

    @Name(CloudSQLUtil.AUTHENTICATION_TYPE)
    @Description("How to authenticate to the database. 'basic' uses the username and password. 'iam' uses Cloud "
        + "SQL IAM database authentication as the service account in Service Account Email.")
    @Nullable
    public String authenticationType;

    @Name(CloudSQLUtil.SERVICE_ACCOUNT_EMAIL)
    @Description("Email of the IAM principal to log in as when the authentication type is 'iam'. For a public "
        + "instance, this is the service account that Data Fusion impersonates. For a private instance, this is "
        + "the identity the Cloud SQL Auth Proxy runs as. The database username is derived from this email.")
    @Macro
    @Nullable
    public String serviceAccountEmail;

    @Override
    public String getConnectionString() {
      if (CloudSQLUtil.PRIVATE_INSTANCE.equalsIgnoreCase(instanceType)) {
        return String.format(
            CloudSQLPostgreSQLConstants.PRIVATE_CLOUDSQL_POSTGRES_CONNECTION_STRING_FORMAT,
            connectionName,
            getPort(),
            database);
      }
      
      return String.format(
          CloudSQLPostgreSQLConstants.PUBLIC_CLOUDSQL_POSTGRES_CONNECTION_STRING_FORMAT,
          database,
          connectionName);
    }

    public int getPort() {
      return port == null ? 5432 : port;
    }

    @Override
    public Map<String, String> getConnectionArguments() {
      Map<String, String> arguments = super.getConnectionArguments();
      if (isIamAuthentication() && !CloudSQLUtil.PRIVATE_INSTANCE.equalsIgnoreCase(instanceType)) {
        // The Cloud SQL Java connector handles TLS; disabling driver-level SSL prevents pgjdbc from hanging.
        arguments.putIfAbsent(CloudSQLUtil.SSL_MODE_PROPERTY, CloudSQLUtil.SSL_MODE_DISABLE);
      }
      return arguments;
    }

    @Override
    public Map<String, String> getDBSpecificArguments() {
      Map<String, String> arguments = new HashMap<>();
      arguments.put(CloudSQLPostgreSQLConstants.CONNECTION_TIMEOUT, String.valueOf(connectionTimeout));
      if (isIamAuthentication()) {
        arguments.putAll(CloudSQLUtil.getIamConnectionArguments(instanceType, serviceAccountEmail));
      }
      return arguments;
    }

    public boolean isIamAuthentication() {
      return CloudSQLUtil.isIamAuthentication(authenticationType);
    }

    @Override
    public String getUser() {
      return isIamAuthentication()
          ? CloudSQLUtil.getIamDatabaseUser(serviceAccountEmail, CloudSQLUtil.CLOUDSQL_POSTGRESQL) : super.getUser();
    }

    @Override
    public String getPassword() {
      if (!isIamAuthentication()) {
        return super.getPassword();
      }
      return getUser() == null ? null : CloudSQLUtil.getIamPassword(instanceType);
    }

    /**
     * Validates the authentication properties.
     *
     * @param collector failure collector
     */
    public void validateAuthentication(FailureCollector collector) {
      CloudSQLUtil.validateAuthentication(collector, authenticationType, instanceType, serviceAccountEmail,
                                          containsMacro(CloudSQLUtil.SERVICE_ACCOUNT_EMAIL));
    }

    public boolean canConnect() {
      return !containsMacro(CloudSQLUtil.CONNECTION_NAME) && !containsMacro(ConnectionConfig.PORT) &&
          !containsMacro(DATABASE);
    }
  }
}
