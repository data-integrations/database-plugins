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

package io.cdap.plugin.cloudsql.mysql;

import io.cdap.cdap.etl.api.PipelineConfigurer;
import io.cdap.cdap.etl.api.StageConfigurer;
import io.cdap.cdap.etl.api.action.ActionContext;
import io.cdap.cdap.etl.api.batch.BatchSinkContext;
import io.cdap.cdap.etl.api.batch.BatchSourceContext;
import io.cdap.cdap.etl.api.connector.ConnectorContext;
import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.ValidationException;
import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import io.cdap.plugin.cloudsql.mysql.CloudSQLMySQLAction.CloudSQLMySQLActionConfig;
import io.cdap.plugin.cloudsql.mysql.CloudSQLMySQLSink.CloudSQLMySQLSinkConfig;
import io.cdap.plugin.cloudsql.mysql.CloudSQLMySQLSource.CloudSQLMySQLSourceConfig;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * Tests for IAM database authentication in the CloudSQL MySQL plugins.
 */
public class CloudSQLMySQLIamAuthTest {

  private static final String SERVICE_ACCOUNT = "my-sa@my-project.iam.gserviceaccount.com";
  private static final String IAM_USER = "my-sa";
  private static final String CONNECTION_NAME = "my-project:us-west1:my-instance";

  @Test
  public void testConnectorBasicAuthentication() {
    CloudSQLMySQLConnectorConfig config = connectorConfig("public", CONNECTION_NAME, "basic");
    Properties properties = config.getConnectionArgumentsProperties();
    Assert.assertEquals("dbuser", properties.getProperty("user"));
    Assert.assertEquals("dbpassword", properties.getProperty("password"));
    Assert.assertNull(properties.getProperty("enableIamAuth"));
    Assert.assertNull(properties.getProperty("cloudSqlTargetPrincipal"));
  }

  @Test
  public void testConnectorWithoutAuthenticationTypeUsesBasic() {
    CloudSQLMySQLConnectorConfig config = connectorConfig("public", CONNECTION_NAME, null);
    Assert.assertFalse(config.isIamAuthentication());
    Assert.assertEquals("dbuser", config.getUser());
    Assert.assertEquals("dbpassword", config.getPassword());
  }

  @Test
  public void testConnectorIamAuthenticationPublicInstance() {
    CloudSQLMySQLConnectorConfig config = connectorConfig("public", CONNECTION_NAME, "iam");
    Assert.assertEquals(IAM_USER, config.getUser());
    Assert.assertEquals("cloudsql-iam-auth", config.getPassword());
    Properties properties = config.getConnectionArgumentsProperties();
    Assert.assertEquals(IAM_USER, properties.getProperty("user"));
    Assert.assertEquals("cloudsql-iam-auth", properties.getProperty("password"));
    Assert.assertEquals("true", properties.getProperty("enableIamAuth"));
    Assert.assertEquals(SERVICE_ACCOUNT, properties.getProperty("cloudSqlTargetPrincipal"));
  }

  @Test
  public void testConnectorIamArgumentsOverrideUserConnectionArguments() {
    CloudSQLMySQLConnectorConfig config = new CloudSQLMySQLConnectorConfig(
      "dbuser", "dbpassword", "cloudsql-mysql",
      "enableIamAuth=false;cloudSqlTargetPrincipal=other@proj.iam.gserviceaccount.com",
      "public", CONNECTION_NAME, "mydb", null, "iam", SERVICE_ACCOUNT);
    Properties properties = config.getConnectionArgumentsProperties();
    Assert.assertEquals("true", properties.getProperty("enableIamAuth"));
    Assert.assertEquals(SERVICE_ACCOUNT, properties.getProperty("cloudSqlTargetPrincipal"));
  }

  @Test
  public void testConnectorIamAuthenticationPrivateInstance() {
    CloudSQLMySQLConnectorConfig config = connectorConfig("private", "10.0.0.2", "iam");
    Assert.assertEquals(IAM_USER, config.getUser());
    Assert.assertNull(config.getPassword());
    Properties properties = config.getConnectionArgumentsProperties();
    Assert.assertEquals(IAM_USER, properties.getProperty("user"));
    Assert.assertNull(properties.getProperty("password"));
    Assert.assertNull(properties.getProperty("enableIamAuth"));
    Assert.assertNull(properties.getProperty("cloudSqlTargetPrincipal"));
  }

  @Test
  public void testConnectorTestRejectsInvalidIamAuthentication() {
    CloudSQLMySQLConnectorConfig invalidConfig = new CloudSQLMySQLConnectorConfig(
      null, null, "cloudsql-mysql", null, "public", CONNECTION_NAME, "mydb", null, "iam", "user@example.com");
    CloudSQLMySQLConnector connector = new CloudSQLMySQLConnector(invalidConfig);
    ConnectorContext context = Mockito.mock(ConnectorContext.class);
    MockFailureCollector collector = new MockFailureCollector();
    Mockito.when(context.getFailureCollector()).thenReturn(collector);
    Assert.assertThrows(ValidationException.class, () -> connector.test(context));
    assertSingleConfigFailure(collector, "serviceAccountEmail");
  }

  @Test
  public void testConnectorCanConnectValidatesAuthentication() {
    Assert.assertTrue(connectorConfig("public", CONNECTION_NAME, "iam").canConnect());
    Assert.assertTrue(connectorConfig("public", CONNECTION_NAME, "basic").canConnect());
    Assert.assertFalse(new CloudSQLMySQLConnectorConfig(
      null, null, "cloudsql-mysql", null, "public", CONNECTION_NAME, "mydb", null, "iam", null).canConnect());
    Assert.assertFalse(new CloudSQLMySQLConnectorConfig(
      null, null, "cloudsql-mysql", null, "public", CONNECTION_NAME, "mydb", null,
      "iam", "user@example.com").canConnect());
    Assert.assertFalse(new CloudSQLMySQLConnectorConfig(
      null, null, "cloudsql-mysql", null, "public", CONNECTION_NAME, "mydb", null,
      "oauth", SERVICE_ACCOUNT).canConnect());
  }

  @Test
  public void testConnectorCanConnectWithMacros() {
    Assert.assertTrue(connectorConfigWithMacros("iam", SERVICE_ACCOUNT, "user", "password").canConnect());
    Assert.assertFalse(connectorConfigWithMacros("iam", SERVICE_ACCOUNT, "jdbcPluginName").canConnect());
    Assert.assertFalse(connectorConfigWithMacros("iam", null, "serviceAccountEmail").canConnect());
    Assert.assertFalse(connectorConfigWithMacros("basic", null, "user").canConnect());
    Assert.assertFalse(connectorConfigWithMacros("basic", null, "password").canConnect());
  }

  @Test
  public void testSourceAndSinkConnectionArgumentsPropagateIamProperties() {
    CloudSQLMySQLConnectorConfig publicConn = connectorConfig("public", CONNECTION_NAME, "iam");
    Map<String, String> sourceArgs =
      new CloudSQLMySQLSourceConfig(false, publicConn, "SELECT 1", 1).getConnectionArguments();
    Assert.assertEquals(IAM_USER, sourceArgs.get("user"));
    Assert.assertEquals("cloudsql-iam-auth", sourceArgs.get("password"));
    Assert.assertEquals("true", sourceArgs.get("enableIamAuth"));
    Assert.assertEquals(SERVICE_ACCOUNT, sourceArgs.get("cloudSqlTargetPrincipal"));

    CloudSQLMySQLConnectorConfig privateConn = connectorConfig("private", "10.0.0.2", "iam");
    Map<String, String> sinkArgs = new CloudSQLMySQLSinkConfig(false, privateConn).getConnectionArguments();
    Assert.assertEquals(IAM_USER, sinkArgs.get("user"));
    Assert.assertFalse(sinkArgs.containsKey("password"));
    Assert.assertFalse(sinkArgs.containsKey("enableIamAuth"));
  }

  @Test
  public void testSourceAndSinkDesignTimeValidate() {
    CloudSQLMySQLSourceConfig nullConnSource = new CloudSQLMySQLSourceConfig(true, null, "SELECT 1", 1) {
      @Override
      public boolean containsMacro(String fieldName) {
        return "connection".equals(fieldName);
      }
    };
    MockFailureCollector sourceNullCollector = new MockFailureCollector();
    nullConnSource.validate(sourceNullCollector);
    assertSingleConfigFailure(sourceNullCollector, "connection");

    CloudSQLMySQLSinkConfig nullConnSink = new CloudSQLMySQLSinkConfig(true, null) {
      @Override
      public boolean containsMacro(String fieldName) {
        return "connection".equals(fieldName);
      }
    };
    MockFailureCollector sinkNullCollector = new MockFailureCollector();
    nullConnSink.validate(sinkNullCollector);
    assertSingleConfigFailure(sinkNullCollector, "connection");

    CloudSQLMySQLConnectorConfig invalidConn = new CloudSQLMySQLConnectorConfig(
      null, null, "cloudsql-mysql", null, "public", CONNECTION_NAME, "mydb", null, "iam", "user@example.com");
    MockFailureCollector sourceInvalidCollector = new MockFailureCollector();
    new CloudSQLMySQLSourceConfig(false, invalidConn, "SELECT 1", 1).validate(sourceInvalidCollector);
    assertSingleConfigFailure(sourceInvalidCollector, "serviceAccountEmail");

    MockFailureCollector sinkInvalidCollector = new MockFailureCollector();
    new CloudSQLMySQLSinkConfig(false, invalidConn).validate(sinkInvalidCollector);
    assertSingleConfigFailure(sinkInvalidCollector, "serviceAccountEmail");
  }

  @Test
  public void testActionIamAuthenticationPublicInstance() {
    CloudSQLMySQLActionConfig config = actionConfig("public", CONNECTION_NAME);
    Map<String, String> arguments = config.getConnectionArguments();
    Assert.assertEquals(IAM_USER, arguments.get("user"));
    Assert.assertEquals("cloudsql-iam-auth", arguments.get("password"));
    Assert.assertEquals("true", arguments.get("enableIamAuth"));
    Assert.assertEquals(SERVICE_ACCOUNT, arguments.get("cloudSqlTargetPrincipal"));
  }

  @Test
  public void testActionIamAuthenticationPrivateInstance() {
    CloudSQLMySQLActionConfig config = actionConfig("private", "10.0.0.2");
    Map<String, String> arguments = config.getConnectionArguments();
    Assert.assertEquals(IAM_USER, arguments.get("user"));
    Assert.assertFalse(arguments.containsKey("password"));
    Assert.assertFalse(arguments.containsKey("enableIamAuth"));
    // The action passes these arguments to the driver as Properties, which rejects null values.
    Properties properties = new Properties();
    properties.putAll(arguments);
  }

  @Test
  public void testActionConfigurePipelineValidatesAuthentication() {
    CloudSQLMySQLActionConfig config = new CloudSQLMySQLActionConfig() {
      @Override
      public boolean containsMacro(String fieldName) {
        return "jdbcPluginName".equals(fieldName);
      }
    };
    config.instanceType = "public";
    config.connectionName = CONNECTION_NAME;
    config.database = "mydb";
    config.authenticationType = "iam";
    config.serviceAccountEmail = "not-an-email";
    CloudSQLMySQLAction action = new CloudSQLMySQLAction(config);
    PipelineConfigurer pipelineConfigurer = Mockito.mock(PipelineConfigurer.class);
    StageConfigurer stageConfigurer = Mockito.mock(StageConfigurer.class);
    MockFailureCollector collector = new MockFailureCollector();
    Mockito.when(pipelineConfigurer.getStageConfigurer()).thenReturn(stageConfigurer);
    Mockito.when(stageConfigurer.getFailureCollector()).thenReturn(collector);
    Assert.assertThrows(ValidationException.class, () -> action.configurePipeline(pipelineConfigurer));
    assertSingleConfigFailure(collector, "serviceAccountEmail");

    CloudSQLMySQLActionConfig macroConfig = new CloudSQLMySQLActionConfig() {
      @Override
      public boolean containsMacro(String fieldName) {
        return "jdbcPluginName".equals(fieldName) || "serviceAccountEmail".equals(fieldName);
      }
    };
    macroConfig.instanceType = "public";
    macroConfig.connectionName = CONNECTION_NAME;
    macroConfig.database = "mydb";
    macroConfig.authenticationType = "iam";
    MockFailureCollector macroCollector = new MockFailureCollector();
    Mockito.when(stageConfigurer.getFailureCollector()).thenReturn(macroCollector);
    new CloudSQLMySQLAction(macroConfig).configurePipeline(pipelineConfigurer);
    Assert.assertTrue(macroCollector.getValidationFailures().isEmpty());
  }

  @Test
  public void testActionRunValidatesAuthenticationAtRuntime() {
    CloudSQLMySQLActionConfig config = actionConfig("public", CONNECTION_NAME);
    config.serviceAccountEmail = "not-a-service-account@example.com";
    CloudSQLMySQLAction action = new CloudSQLMySQLAction(config);
    ActionContext context = Mockito.mock(ActionContext.class);
    MockFailureCollector collector = new MockFailureCollector();
    Mockito.when(context.getFailureCollector()).thenReturn(collector);
    Assert.assertThrows(ValidationException.class, () -> action.run(context));
    assertSingleConfigFailure(collector, "serviceAccountEmail");
  }

  @Test
  public void testSourcePrepareRunValidatesAuthenticationAtRuntime() {
    CloudSQLMySQLConnectorConfig invalidConn = new CloudSQLMySQLConnectorConfig(
      null, null, "cloudsql-mysql", null, "public", CONNECTION_NAME, "mydb", null, "iam", "not-an-email");
    CloudSQLMySQLSourceConfig sourceConfig = new CloudSQLMySQLSourceConfig(false, invalidConn, "SELECT 1", 1);
    CloudSQLMySQLSource source = new CloudSQLMySQLSource(sourceConfig);
    BatchSourceContext context = Mockito.mock(BatchSourceContext.class);
    MockFailureCollector collector = new MockFailureCollector();
    Mockito.when(context.getFailureCollector()).thenReturn(collector);
    Assert.assertThrows(ValidationException.class, () -> source.prepareRun(context));
    assertSingleConfigFailure(collector, "serviceAccountEmail");
  }

  @Test
  public void testSinkPrepareRunValidatesAuthenticationAtRuntime() {
    CloudSQLMySQLConnectorConfig invalidConn = new CloudSQLMySQLConnectorConfig(
      null, null, "cloudsql-mysql", null, "public", CONNECTION_NAME, "mydb", null, "iam", "not-an-email");
    CloudSQLMySQLSinkConfig sinkConfig = new CloudSQLMySQLSinkConfig(false, invalidConn);
    CloudSQLMySQLSink sink = new CloudSQLMySQLSink(sinkConfig);
    BatchSinkContext context = Mockito.mock(BatchSinkContext.class);
    MockFailureCollector collector = new MockFailureCollector();
    Mockito.when(context.getFailureCollector()).thenReturn(collector);
    Assert.assertThrows(ValidationException.class, () -> sink.prepareRun(context));
    assertSingleConfigFailure(collector, "serviceAccountEmail");
  }

  private static void assertSingleConfigFailure(MockFailureCollector collector, String expectedProperty) {
    Assert.assertEquals(1, collector.getValidationFailures().size());
    ValidationFailure failure = collector.getValidationFailures().get(0);
    Assert.assertEquals(1, failure.getCauses().size());
    Assert.assertEquals(expectedProperty, failure.getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
  }

  private static CloudSQLMySQLConnectorConfig connectorConfig(String instanceType, String connectionName,
      String authenticationType) {
    return new CloudSQLMySQLConnectorConfig("dbuser", "dbpassword", "cloudsql-mysql", null, instanceType,
      connectionName, "mydb", null, authenticationType, SERVICE_ACCOUNT);
  }

  private static CloudSQLMySQLConnectorConfig connectorConfigWithMacros(String authenticationType,
      String serviceAccountEmail, String... macroFields) {
    Set<String> macros = new HashSet<>(Arrays.asList(macroFields));
    return new CloudSQLMySQLConnectorConfig("dbuser", "dbpassword", "cloudsql-mysql", null, "public",
      CONNECTION_NAME, "mydb", null, authenticationType, serviceAccountEmail) {
      @Override
      public boolean containsMacro(String fieldName) {
        return macros.contains(fieldName);
      }
    };
  }

  private static CloudSQLMySQLActionConfig actionConfig(String instanceType, String connectionName) {
    CloudSQLMySQLActionConfig config = new CloudSQLMySQLActionConfig();
    config.instanceType = instanceType;
    config.connectionName = connectionName;
    config.database = "mydb";
    config.authenticationType = "iam";
    config.serviceAccountEmail = SERVICE_ACCOUNT;
    return config;
  }
}
