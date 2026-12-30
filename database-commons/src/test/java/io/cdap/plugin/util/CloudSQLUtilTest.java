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

package io.cdap.plugin.util;

import io.cdap.cdap.etl.api.validation.CauseAttributes;
import io.cdap.cdap.etl.api.validation.ValidationFailure;
import io.cdap.cdap.etl.mock.validation.MockFailureCollector;
import org.junit.Assert;
import org.junit.Test;

import java.util.List;
import java.util.Map;

public class CloudSQLUtilTest {

  private static final String SERVICE_ACCOUNT = "my-sa@my-project.iam.gserviceaccount.com";

  @Test
  public void testIsIamAuthentication() {
    Assert.assertTrue(CloudSQLUtil.isIamAuthentication("iam"));
    Assert.assertTrue(CloudSQLUtil.isIamAuthentication("IAM"));
    Assert.assertFalse(CloudSQLUtil.isIamAuthentication("basic"));
    Assert.assertFalse(CloudSQLUtil.isIamAuthentication(null));
  }

  @Test
  public void testIamDatabaseUser() {
    Assert.assertEquals("my-sa@my-project.iam",
                        CloudSQLUtil.getIamDatabaseUser(SERVICE_ACCOUNT, CloudSQLUtil.CLOUDSQL_POSTGRESQL));
    Assert.assertEquals("my-sa@my-project.iam",
                        CloudSQLUtil.getIamDatabaseUser("My-SA@My-Project.iam.GSERVICEACCOUNT.COM",
                                                        CloudSQLUtil.CLOUDSQL_POSTGRESQL));
    Assert.assertEquals("my-sa",
                        CloudSQLUtil.getIamDatabaseUser("My-SA@My-Project.iam.gserviceaccount.com",
                                                        CloudSQLUtil.CLOUDSQL_MYSQL));
    Assert.assertEquals("user@example.com",
                        CloudSQLUtil.getIamDatabaseUser(" User@Example.COM ", CloudSQLUtil.CLOUDSQL_POSTGRESQL));
    Assert.assertEquals("user", CloudSQLUtil.getIamDatabaseUser("User@Example.COM", CloudSQLUtil.CLOUDSQL_MYSQL));
    Assert.assertNull(CloudSQLUtil.getIamDatabaseUser(null, CloudSQLUtil.CLOUDSQL_MYSQL));
    Assert.assertNull(CloudSQLUtil.getIamDatabaseUser("", CloudSQLUtil.CLOUDSQL_POSTGRESQL));
    Assert.assertNull(CloudSQLUtil.getIamDatabaseUser("   ", CloudSQLUtil.CLOUDSQL_POSTGRESQL));
  }

  @Test
  public void testIamDatabaseUserRejectsUnsupportedDatabaseType() {
    Assert.assertThrows(IllegalArgumentException.class,
                        () -> CloudSQLUtil.getIamDatabaseUser(SERVICE_ACCOUNT, "Oracle"));
    Assert.assertThrows(IllegalArgumentException.class,
                        () -> CloudSQLUtil.getIamDatabaseUser(SERVICE_ACCOUNT, null));
  }

  @Test
  public void testIamPassword() {
    Assert.assertEquals("cloudsql-iam-auth", CloudSQLUtil.getIamPassword("public"));
    Assert.assertEquals("cloudsql-iam-auth", CloudSQLUtil.getIamPassword(null));
    Assert.assertNull(CloudSQLUtil.getIamPassword("private"));
  }

  @Test
  public void testResolveUserAndPassword() {
    Assert.assertEquals("my-sa",
                        CloudSQLUtil.resolveUser("iam", SERVICE_ACCOUNT, CloudSQLUtil.CLOUDSQL_MYSQL, "basic-user"));
    Assert.assertEquals("my-sa@my-project.iam",
                        CloudSQLUtil.resolveUser("iam", SERVICE_ACCOUNT, CloudSQLUtil.CLOUDSQL_POSTGRESQL,
                                                 "basic-user"));
    Assert.assertEquals("basic-user",
                        CloudSQLUtil.resolveUser("basic", SERVICE_ACCOUNT, CloudSQLUtil.CLOUDSQL_MYSQL, "basic-user"));
    Assert.assertEquals("basic-user",
                        CloudSQLUtil.resolveUser(null, SERVICE_ACCOUNT, CloudSQLUtil.CLOUDSQL_MYSQL, "basic-user"));

    Assert.assertEquals("cloudsql-iam-auth",
                        CloudSQLUtil.resolvePassword("iam", SERVICE_ACCOUNT, "public", "basic-pass"));
    Assert.assertNull(CloudSQLUtil.resolvePassword("iam", SERVICE_ACCOUNT, "private", "basic-pass"));
    Assert.assertNull(CloudSQLUtil.resolvePassword("iam", null, "public", "basic-pass"));
    Assert.assertNull(CloudSQLUtil.resolvePassword("iam", "", "public", "basic-pass"));
    Assert.assertNull(CloudSQLUtil.resolvePassword("iam", "   ", "public", "basic-pass"));
    Assert.assertEquals("basic-pass",
                        CloudSQLUtil.resolvePassword("basic", SERVICE_ACCOUNT, "public", "basic-pass"));
    Assert.assertEquals("basic-pass",
                        CloudSQLUtil.resolvePassword(null, SERVICE_ACCOUNT, "private", "basic-pass"));
  }

  @Test
  public void testIamConnectionArgumentsForPublicInstance() {
    Map<String, String> arguments = CloudSQLUtil.getIamConnectionArguments("public", SERVICE_ACCOUNT);
    Assert.assertEquals(2, arguments.size());
    Assert.assertEquals("true", arguments.get("enableIamAuth"));
    Assert.assertEquals(SERVICE_ACCOUNT, arguments.get("cloudSqlTargetPrincipal"));
    Assert.assertTrue(CloudSQLUtil.getIamConnectionArguments("public", "   ").isEmpty());
  }

  @Test
  public void testIamConnectionArgumentsForPrivateInstance() {
    Assert.assertTrue(CloudSQLUtil.getIamConnectionArguments("private", SERVICE_ACCOUNT).isEmpty());
  }

  @Test
  public void testValidateBasicAuthentication() {
    Assert.assertTrue(validate(null, "public", null, false).isEmpty());
    Assert.assertTrue(validate("", "public", null, false).isEmpty());
    Assert.assertTrue(validate("basic", "public", null, false).isEmpty());
  }

  @Test
  public void testValidateInvalidAuthenticationType() {
    ValidationFailure failure = assertSingleFailure(validate("oauth", "public", null, false), "authenticationType");
    Assert.assertEquals("Invalid authentication type 'oauth'.", failure.getMessage());
  }

  @Test
  public void testValidateIamAuthentication() {
    Assert.assertTrue(validate("iam", "public", SERVICE_ACCOUNT, false).isEmpty());
    Assert.assertTrue(validate("iam", "public", "My-SA@My-Project.iam.GSERVICEACCOUNT.COM", false).isEmpty());
    Assert.assertTrue(validate("iam", "private", SERVICE_ACCOUNT, false).isEmpty());
    Assert.assertTrue(validate("iam", "private", "user@example.com", false).isEmpty());
    Assert.assertTrue(validate("iam", "public", "${sa}", true).isEmpty());
  }

  @Test
  public void testValidateIamAuthenticationWithoutServiceAccount() {
    ValidationFailure nullFailure = assertSingleFailure(validate("iam", "public", null, false), "serviceAccountEmail");
    Assert.assertEquals("Service Account Email is required for IAM authentication.", nullFailure.getMessage());
    ValidationFailure blankFailure =
      assertSingleFailure(validate("iam", "public", "   ", false), "serviceAccountEmail");
    Assert.assertEquals("Service Account Email is required for IAM authentication.", blankFailure.getMessage());
  }

  @Test
  public void testValidateIamAuthenticationWithInvalidEmail() {
    for (String invalid : new String[]{"not-an-email", "foo@.gserviceaccount.com", "foo@bar..com", "foo@bar.com."}) {
      ValidationFailure failure =
        assertSingleFailure(validate("iam", "public", invalid, false), "serviceAccountEmail");
      Assert.assertEquals(String.format("Service Account Email '%s' is not a valid email address.", invalid),
                          failure.getMessage());
      Assert.assertFalse("Expected invalid email: " + invalid,
                         CloudSQLUtil.isAuthenticationValid("iam", "public", invalid, false));
    }
  }

  @Test
  public void testValidateIamAuthenticationPublicInstanceRequiresServiceAccount() {
    ValidationFailure failure =
      assertSingleFailure(validate("iam", "public", "user@example.com", false), "serviceAccountEmail");
    Assert.assertEquals("'user@example.com' is not a service account. IAM authentication to a public instance "
                          + "impersonates a service account.", failure.getMessage());
  }

  @Test
  public void testIsAuthenticationValid() {
    Assert.assertTrue(CloudSQLUtil.isAuthenticationValid(null, "public", null, false));
    Assert.assertTrue(CloudSQLUtil.isAuthenticationValid("", "public", null, false));
    Assert.assertTrue(CloudSQLUtil.isAuthenticationValid("basic", "public", null, false));
    Assert.assertFalse(CloudSQLUtil.isAuthenticationValid("oauth", "public", null, false));
    Assert.assertTrue(CloudSQLUtil.isAuthenticationValid("iam", "public", SERVICE_ACCOUNT, false));
    Assert.assertTrue(CloudSQLUtil.isAuthenticationValid("iam", "private", "user@example.com", false));
    Assert.assertFalse(CloudSQLUtil.isAuthenticationValid("iam", "public", "${sa}", true));
    Assert.assertFalse(CloudSQLUtil.isAuthenticationValid("iam", "public", "   ", false));
    Assert.assertFalse(CloudSQLUtil.isAuthenticationValid("iam", "public", "user@example.com", false));
    Assert.assertFalse(CloudSQLUtil.isAuthenticationValid("iam", "public", "foo@.gserviceaccount.com", false));
  }

  private static List<ValidationFailure> validate(String authenticationType, String instanceType,
                                                  String serviceAccountEmail, boolean isMacro) {
    MockFailureCollector collector = new MockFailureCollector();
    CloudSQLUtil.validateAuthentication(collector, authenticationType, instanceType, serviceAccountEmail, isMacro);
    return collector.getValidationFailures();
  }

  private static ValidationFailure assertSingleFailure(List<ValidationFailure> failures, String property) {
    Assert.assertEquals(1, failures.size());
    ValidationFailure failure = failures.get(0);
    Assert.assertEquals(1, failure.getCauses().size());
    Assert.assertEquals(property, failure.getCauses().get(0).getAttribute(CauseAttributes.STAGE_CONFIG));
    return failure;
  }
}
