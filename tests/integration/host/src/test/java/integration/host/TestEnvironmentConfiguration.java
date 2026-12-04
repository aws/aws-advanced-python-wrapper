/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License").
 * You may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package integration.host;

import integration.DebugEnv;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

public class TestEnvironmentConfiguration {

  public boolean excludeDocker =
      Boolean.parseBoolean(System.getProperty("exclude-docker", "false"));
  public boolean excludeAurora =
      Boolean.parseBoolean(System.getProperty("exclude-aurora", "false"));
  public boolean excludeMultiAzCluster =
      Boolean.parseBoolean(System.getProperty("exclude-multi-az-cluster", "false"));
  public boolean excludeMultiAzInstance =
      Boolean.parseBoolean(System.getProperty("exclude-multi-az-instance", "false"));
  public boolean excludePerformance =
      Boolean.parseBoolean(System.getProperty("exclude-performance", "false"));
  public boolean excludeMysqlEngine =
      Boolean.parseBoolean(System.getProperty("exclude-mysql-engine", "false"));
  public boolean excludeMysqlDriver =
      Boolean.parseBoolean(System.getProperty("exclude-mysql-driver", "false"));
  public boolean excludePgEngine =
      Boolean.parseBoolean(System.getProperty("exclude-pg-engine", "false"));
  public boolean excludePgDriver =
      Boolean.parseBoolean(System.getProperty("exclude-pg-driver", "false"));
  public boolean excludeSyncDrivers =
      Boolean.parseBoolean(System.getProperty("exclude-sync-drivers", "false"));
  public boolean excludeAsyncDrivers =
      Boolean.parseBoolean(System.getProperty("exclude-async-drivers", "false"));
  public boolean excludeFailover =
      Boolean.parseBoolean(System.getProperty("exclude-failover", "false"));
  public boolean excludeIam =
      Boolean.parseBoolean(System.getProperty("exclude-iam", "false"));
  public boolean excludeSecretsManager =
      Boolean.parseBoolean(System.getProperty("exclude-secrets-manager", "false"));
  public boolean testAutoscalingOnly =
      Boolean.parseBoolean(System.getProperty("test-autoscaling", "false"));
  public boolean testKmsEncryptionOnly =
      Boolean.parseBoolean(System.getProperty("test-kms-encryption", "false"));
  public boolean excludeKmsLocalstack =
      Boolean.parseBoolean(System.getProperty("exclude-kms-localstack", "false"));

  public boolean excludeInstances1 =
      Boolean.parseBoolean(System.getProperty("exclude-instances-1", "false"));
  public boolean excludeInstances2 =
      Boolean.parseBoolean(System.getProperty("exclude-instances-2", "false"));
  public boolean excludeInstances3 =
      Boolean.parseBoolean(System.getProperty("exclude-instances-3", "false"));
  public boolean excludeInstances5 =
      Boolean.parseBoolean(System.getProperty("exclude-instances-5", "false"));

  public boolean excludeTracesTelemetry =
      Boolean.parseBoolean(System.getProperty("exclude-traces-telemetry", "false"));
  public boolean excludeMetricsTelemetry =
      Boolean.parseBoolean(System.getProperty("exclude-metrics-telemetry", "false"));
  public boolean excludeBlueGreen =
      Boolean.parseBoolean(System.getProperty("exclude-bg", "true"));
  public boolean testBlueGreenOnly =
      Boolean.parseBoolean(System.getProperty("test-bg-only", "false"));

  public boolean excludePython310 =
      Boolean.parseBoolean(System.getProperty("exclude-python-3-10", "false"));
  public boolean excludePython311 =
      Boolean.parseBoolean(System.getProperty("exclude-python-3-11", "false"));
  public boolean excludePython312 =
      Boolean.parseBoolean(System.getProperty("exclude-python-3-12", "false"));
  public boolean excludePython313 =
      Boolean.parseBoolean(System.getProperty("exclude-python-3-13", "false"));
  public boolean excludePython314 =
      Boolean.parseBoolean(System.getProperty("exclude-python-3-14", "false"));

  public String testFilter = System.getenv("FILTER");

  public String rdsDbRegion = System.getenv("RDS_DB_REGION");

  public boolean reuseRdsDb = Boolean.parseBoolean(System.getenv("REUSE_RDS_DB"));
  public boolean skipIpAuthorization = Boolean.parseBoolean(System.getenv("SKIP_IP_AUTHORIZATION"));
  public boolean sweepDryRun = !"false".equalsIgnoreCase(System.getenv("SWEEP_DRY_RUN"));
  public String rdsDbName = System.getenv("RDS_DB_NAME"); // "cluster-mysql", "instance-name", "cluster-multi-az-name"
  public String rdsDbDomain =
      System.getenv("RDS_DB_DOMAIN"); // "XYZ.us-west-2.rds.amazonaws.com"

  public String rdsEndpoint =
      System.getenv("RDS_ENDPOINT"); // "https://rds-int.amazon.com"

  // Expected values: "latest", "default", or engine version, for example, "15.4"
  // If left as empty, will use default version
  public String mysqlVersion =
      System.getenv("MYSQL_VERSION");
  public String pgVersion =
      System.getenv("PG_VERSION");

  public String dbName = System.getenv("DB_DATABASE_NAME");
  public String dbUsername = System.getenv("DB_USERNAME");
  public String dbPassword = System.getenv("DB_PASSWORD");

  public String awsAccessKeyId = System.getenv("AWS_ACCESS_KEY_ID");
  public String awsSecretAccessKey = System.getenv("AWS_SECRET_ACCESS_KEY");
  public String awsSessionToken = System.getenv("AWS_SESSION_TOKEN");

  public String iamUser = System.getenv("IAM_USER");

  public String kmsKeyArn = System.getenv("KMS_KEY_ARN");
  public String kmsKeyAlias = System.getenv("KMS_KEY_ALIAS");
  public String kmsRegion = System.getenv("KMS_REGION");
  public String kmsDecryptOnlyRoleArn = System.getenv("KMS_DECRYPT_ONLY_ROLE_ARN");
  // Read as the Ruby wrapper reads it.
  public boolean kmsAllowKeyCreation = Arrays.asList("1", "true", "yes").contains(
      Objects.toString(System.getenv("KMS_ALLOW_KEY_CREATION"), "").trim().toLowerCase(Locale.ROOT));
  public boolean kmsManualTests = "1".equals(System.getenv("KMS_MANUAL_TESTS"));

  final String numInstancesVar = System.getenv("NUM_INSTANCES");
  final Integer numInstances = numInstancesVar == null ? null : Integer.parseInt(numInstancesVar);

  public DebugEnv debugEnv = DebugEnv.fromEnv();
}
