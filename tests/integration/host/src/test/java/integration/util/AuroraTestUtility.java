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

package integration.util;

import static integration.DatabaseEngineDeployment.RDS_MULTI_AZ_INSTANCE;
import static org.junit.jupiter.api.Assertions.fail;

import integration.DatabaseEngine;
import integration.DatabaseEngineDeployment;
import integration.TestEnvironmentFeatures;
import integration.TestEnvironmentRequest;
import integration.TestInstanceInfo;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.net.UnknownHostException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import org.checkerframework.checker.nullness.qual.Nullable;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.waiters.WaiterResponse;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.api.RetryStrategy;
import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.ec2.model.DescribeSecurityGroupRulesRequest;
import software.amazon.awssdk.services.ec2.model.DescribeSecurityGroupRulesResponse;
import software.amazon.awssdk.services.ec2.model.DescribeSecurityGroupsRequest;
import software.amazon.awssdk.services.ec2.model.DescribeSecurityGroupsResponse;
import software.amazon.awssdk.services.ec2.model.Ec2Exception;
import software.amazon.awssdk.services.ec2.model.IpPermission;
import software.amazon.awssdk.services.ec2.model.IpRange;
import software.amazon.awssdk.services.ec2.model.RevokeSecurityGroupIngressRequest;
import software.amazon.awssdk.services.ec2.model.SecurityGroup;
import software.amazon.awssdk.services.ec2.model.SecurityGroupRule;
import software.amazon.awssdk.services.rds.RdsClient;
import software.amazon.awssdk.services.rds.RdsClientBuilder;
import software.amazon.awssdk.services.rds.model.ApplyMethod;
import software.amazon.awssdk.services.rds.model.BlueGreenDeployment;
import software.amazon.awssdk.services.rds.model.BlueGreenDeploymentNotFoundException;
import software.amazon.awssdk.services.rds.model.CreateBlueGreenDeploymentRequest;
import software.amazon.awssdk.services.rds.model.CreateBlueGreenDeploymentResponse;
import software.amazon.awssdk.services.rds.model.CreateDbClusterParameterGroupRequest;
import software.amazon.awssdk.services.rds.model.CreateDbClusterParameterGroupResponse;
import software.amazon.awssdk.services.rds.model.CreateDbClusterRequest;
import software.amazon.awssdk.services.rds.model.CreateDbInstanceRequest;
import software.amazon.awssdk.services.rds.model.DBCluster;
import software.amazon.awssdk.services.rds.model.DBClusterMember;
import software.amazon.awssdk.services.rds.model.DBClusterParameterGroup;
import software.amazon.awssdk.services.rds.model.DBEngineVersion;
import software.amazon.awssdk.services.rds.model.DBInstance;
import software.amazon.awssdk.services.rds.model.DBParameterGroup;
import software.amazon.awssdk.services.rds.model.DbClusterNotFoundException;
import software.amazon.awssdk.services.rds.model.DbInstanceNotFoundException;
import software.amazon.awssdk.services.rds.model.DeleteBlueGreenDeploymentRequest;
import software.amazon.awssdk.services.rds.model.DeleteBlueGreenDeploymentResponse;
import software.amazon.awssdk.services.rds.model.DeleteDbClusterParameterGroupRequest;
import software.amazon.awssdk.services.rds.model.DeleteDbClusterResponse;
import software.amazon.awssdk.services.rds.model.DeleteDbInstanceRequest;
import software.amazon.awssdk.services.rds.model.DeleteDbInstanceResponse;
import software.amazon.awssdk.services.rds.model.DescribeBlueGreenDeploymentsResponse;
import software.amazon.awssdk.services.rds.model.DescribeDbClusterParameterGroupsResponse;
import software.amazon.awssdk.services.rds.model.DescribeDbClustersRequest;
import software.amazon.awssdk.services.rds.model.DescribeDbClustersResponse;
import software.amazon.awssdk.services.rds.model.DescribeDbEngineVersionsRequest;
import software.amazon.awssdk.services.rds.model.DescribeDbEngineVersionsResponse;
import software.amazon.awssdk.services.rds.model.DescribeDbInstancesRequest;
import software.amazon.awssdk.services.rds.model.DescribeDbInstancesResponse;
import software.amazon.awssdk.services.rds.model.DescribeDbParameterGroupsResponse;
import software.amazon.awssdk.services.rds.model.Filter;
import software.amazon.awssdk.services.rds.model.InvalidDbClusterStateException;
import software.amazon.awssdk.services.rds.model.InvalidDbInstanceStateException;
import software.amazon.awssdk.services.rds.model.ListTagsForResourceRequest;
import software.amazon.awssdk.services.rds.model.ListTagsForResourceResponse;
import software.amazon.awssdk.services.rds.model.ModifyDbClusterParameterGroupRequest;
import software.amazon.awssdk.services.rds.model.ModifyDbClusterParameterGroupResponse;
import software.amazon.awssdk.services.rds.model.Parameter;
import software.amazon.awssdk.services.rds.model.PromoteReadReplicaDbClusterRequest;
import software.amazon.awssdk.services.rds.model.PromoteReadReplicaDbClusterResponse;
import software.amazon.awssdk.services.rds.model.PromoteReadReplicaRequest;
import software.amazon.awssdk.services.rds.model.PromoteReadReplicaResponse;
import software.amazon.awssdk.services.rds.model.RdsException;
import software.amazon.awssdk.services.rds.model.Tag;
import software.amazon.awssdk.services.rds.waiters.RdsWaiter;
import software.amazon.awssdk.utils.builder.SdkBuilder;

/**
 * Provides useful functions for RDS integration testing. To use this functionality the following environment variables
 * must be defined: - AWS_ACCESS_KEY_ID - AWS_SECRET_ACCESS_KEY
 */
public class AuroraTestUtility {

  private static final Logger LOGGER = Logger.getLogger(AuroraTestUtility.class.getName());
  private static final String DUPLICATE_IP_ERROR_CODE = "InvalidPermission.Duplicate";
  private static final String DEFAULT_SECURITY_GROUP = "default";
  private static final int[] TEST_DATABASE_PORTS = {3306, 5432};
  private static final String DEFAULT_STORAGE_TYPE = "gp3";
  private static final int DEFAULT_IOPS = 64000;
  private static final int DEFAULT_ALLOCATED_STORAGE = 400;
  private static final int MULTI_AZ_SIZE = 3;
  private static final int RDS_API_MAX_RETRY_ATTEMPTS = 13;
  private static final long CLEANUP_AGE_HOURS = 12;

  private final RdsClient rdsClient;
  private final Ec2Client ec2Client;

  public AuroraTestUtility(
      String region, String rdsEndpoint, String awsAccessKeyId, String awsSecretAccessKey, String awsSessionToken) {
    this(
        getRegionInternal(region),
        rdsEndpoint,
        StaticCredentialsProvider.create(
            StringUtils.isNullOrEmpty(awsSessionToken)
                ? AwsBasicCredentials.create(awsAccessKeyId, awsSecretAccessKey)
                : AwsSessionCredentials.create(awsAccessKeyId, awsSecretAccessKey, awsSessionToken)));
  }

  /**
   * Creates a TestUtility instance. As part of the creation, an RdsClient and Ec2Client are initialized.
   *
   * @param region              The AWS region for the cluster(s) the tests will be running against, refer to
   *                            <a
   *                            href="https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts
   *                            .RegionsAndAvailabilityZones.html">
   *                            Regions, Availability Zones, and Local Zones</a>
   * @param credentialsProvider The AWS credential provider to use to initialize the RdsClient and Ec2Client.
   */
  public AuroraTestUtility(Region region, String rdsEndpoint, AwsCredentialsProvider credentialsProvider) {
    // Parallel test jobs in one account hit "Rate exceeded" on the RDS and EC2 APIs, which would
    // otherwise fail the environment build.
    final ClientOverrideConfiguration overrideConfiguration = ClientOverrideConfiguration.builder()
        .retryStrategy(buildThrottlingResilientRetryStrategy())
        .build();

    final RdsClientBuilder rdsClientBuilder = RdsClient.builder()
        .region(region)
        .credentialsProvider(credentialsProvider)
        .overrideConfiguration(overrideConfiguration);

    if (!StringUtils.isNullOrEmpty(rdsEndpoint)) {
      try {
        rdsClientBuilder.endpointOverride(new URI(rdsEndpoint));
      } catch (URISyntaxException e) {
        throw new RuntimeException(e);
      }
    }

    rdsClient = rdsClientBuilder.build();
    ec2Client = Ec2Client.builder()
        .region(region)
        .credentialsProvider(credentialsProvider)
        .overrideConfiguration(overrideConfiguration)
        .build();
  }

  private static RetryStrategy buildThrottlingResilientRetryStrategy() {
    return AwsRetryStrategy.adaptiveRetryStrategy()
        .toBuilder()
        .maxAttempts(RDS_API_MAX_RETRY_ATTEMPTS)
        .build();
  }

  protected static Region getRegionInternal(String rdsRegion) {
    Optional<Region> regionOptional =
        Region.regions().stream().filter(r -> r.id().equalsIgnoreCase(rdsRegion)).findFirst();

    if (regionOptional.isPresent()) {
      return regionOptional.get();
    }
    throw new IllegalArgumentException(String.format("Unknown AWS region '%s'.", rdsRegion));
  }

  /**
   * Creates an RDS cluster based on the passed in details. After the cluster is created, this method will wait
   * until it is available, adds the current IP address to the default security group, and create a database with the
   * given name within the cluster.
   *
   * @param username      the master username for access to the database
   * @param password      the master password for access to the database
   * @param dbName        the database to create within the cluster
   * @param identifier    the cluster identifier
   * @param deployment    the engine deployment to use
   * @param region        the region that the cluster should be created in
   * @param engine        the engine to use, refer to
   *                      <a href="https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/rds/model/CreateDbClusterRequest.Builder.html#engine(java.lang.String)">CreateDbClusterRequest.engine</a>
   * @param instanceClass the instance class, refer to
   *                      <a href="https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts.DBInstanceClass.Support.html">Supported instance classes</a>
   * @param version       the database engine's version
   * @param numInstances  the number of instances to create for the cluster
   * @throws InterruptedException when clusters have not started after 30 minutes
   */
  public void createCluster(
      String username,
      String password,
      String dbName,
      String identifier,
      DatabaseEngineDeployment deployment,
      String region,
      String engine,
      String instanceClass,
      String version,
      @Nullable String clusterParameterGroupName,
      int numInstances)
      throws InterruptedException {

    switch (deployment) {
      case AURORA:
        createAuroraCluster(
            username, password, dbName, identifier, region, engine, instanceClass,
            version, clusterParameterGroupName, numInstances);
        break;
      case RDS_MULTI_AZ_CLUSTER:
        if (numInstances != MULTI_AZ_SIZE) {
          throw new RuntimeException(
              "A multi-az cluster with " + numInstances + " instances was requested, but multi-az clusters must have "
                  + MULTI_AZ_SIZE + " instances.");
        }
        createMultiAzCluster(
            username, password, dbName, identifier, region, engine, instanceClass, version);
        break;
      default:
        throw new UnsupportedOperationException(deployment.toString());
    }
  }

  public String createMultiAzInstance(
      String username,
      String password,
      String dbName,
      String identifier,
      DatabaseEngineDeployment deployment,
      String engine,
      String instanceClass,
      String version,
      ArrayList<TestInstanceInfo> instances) {

    if (deployment != RDS_MULTI_AZ_INSTANCE) {
      throw new UnsupportedOperationException(deployment.toString());
    }

    rdsClient.createDBInstance(CreateDbInstanceRequest.builder()
        .dbInstanceIdentifier(identifier)
        .publiclyAccessible(true)
        .dbName(dbName)
        .masterUsername(username)
        .masterUserPassword(password)
        .enableIAMDatabaseAuthentication(true)
        .multiAZ(true)
        .engine(engine)
        .engineVersion(version)
        .dbInstanceClass(instanceClass)
        .enablePerformanceInsights(false)
        .backupRetentionPeriod(1)
        .storageEncrypted(true)
        .storageType(DEFAULT_STORAGE_TYPE)
        .allocatedStorage(DEFAULT_ALLOCATED_STORAGE)
        .iops(DEFAULT_IOPS)
        .tags(this.getTag())
        .build());

    // Wait for all instances to be up
    final RdsWaiter waiter = rdsClient.waiter();
    WaiterResponse<DescribeDbInstancesResponse> waiterResponse =
        waiter.waitUntilDBInstanceAvailable(
            (requestBuilder) ->
                requestBuilder.filters(
                    Filter.builder().name("db-instance-id").values(identifier).build()),
            (configurationBuilder) -> configurationBuilder.maxAttempts(240).waitTimeout(Duration.ofMinutes(240)));

    if (waiterResponse.matched().exception().isPresent()) {
      deleteMultiAzInstance(identifier, false);
      throw new RuntimeException(
          "Unable to start AWS RDS Instance after waiting for 240 minutes");
    }

    DescribeDbInstancesResponse dbInstancesResult = waiterResponse.matched().response().orElse(null);
    if (dbInstancesResult == null) {
      throw new RuntimeException("Unable to get instance details.");
    }

    final String endpoint = dbInstancesResult.dbInstances().get(0).endpoint().address();
    final String rdsDomainPrefix = endpoint.substring(endpoint.indexOf('.') + 1);

    for (DBInstance instance : dbInstancesResult.dbInstances()) {
      instances.add(
          new TestInstanceInfo(
              instance.dbInstanceIdentifier(),
              instance.endpoint().address(),
              instance.endpoint().port()));
    }

    return rdsDomainPrefix;
  }

  /**
   * Creates an RDS Aurora cluster based on the passed in details. After the cluster is created, this method will wait
   * until it is available, adds the current IP address to the default security group, and create a database with the
   * given name within the cluster.
   *
   * @param username      the master username for access to the database
   * @param password      the master password for access to the database
   * @param dbName        the database to create within the cluster
   * @param identifier    the cluster identifier
   * @param region        the region that the cluster should be created in
   * @param engine        the engine to use, refer to
   *                      <a href="https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/rds/model/CreateDbClusterRequest.Builder.html#engine(java.lang.String)">CreateDbClusterRequest.engine</a>
   * @param instanceClass the instance class, refer to
   *                      <a href="https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts.DBInstanceClass.Support.html">Supported instance classes</a>
   * @param version       the database engine's version
   * @param numInstances  the number of instances to create for the cluster
   * @throws InterruptedException when clusters have not started after 30 minutes
   */
  public void createAuroraCluster(
      String username,
      String password,
      String dbName,
      String identifier,
      String region,
      String engine,
      String instanceClass,
      String version,
      @Nullable String clusterParameterGroupName,
      int numInstances)
      throws InterruptedException {
    final CreateDbClusterRequest dbClusterRequest =
        CreateDbClusterRequest.builder()
            .dbClusterIdentifier(identifier)
            .databaseName(dbName)
            .masterUsername(username)
            .masterUserPassword(password)
            .sourceRegion(region)
            .enableIAMDatabaseAuthentication(true)
            .engine(engine)
            .engineVersion(version)
            .storageEncrypted(true)
            .tags(this.getTag())
            .dbClusterParameterGroupName(clusterParameterGroupName)
            .build();

    rdsClient.createDBCluster(dbClusterRequest);

    // Create Instances
    for (int i = 1; i <= numInstances; i++) {
      final String instanceName = identifier + "-" + i;
      rdsClient.createDBInstance(
          CreateDbInstanceRequest.builder()
              .dbClusterIdentifier(identifier)
              .dbInstanceIdentifier(instanceName)
              .dbInstanceClass(instanceClass)
              .engine(engine)
              .engineVersion(version)
              .publiclyAccessible(true)
              .tags(this.getTag())
              .build());
    }

    // Wait for all instances to be up
    final RdsWaiter waiter = rdsClient.waiter();
    WaiterResponse<DescribeDbInstancesResponse> waiterResponse =
        waiter.waitUntilDBInstanceAvailable(
            (requestBuilder) ->
                requestBuilder.filters(
                    Filter.builder().name("db-cluster-id").values(identifier).build()),
            (configurationBuilder) -> configurationBuilder.maxAttempts(480).waitTimeout(Duration.ofMinutes(240)));

    if (waiterResponse.matched().exception().isPresent()) {
      deleteCluster(identifier, DatabaseEngineDeployment.AURORA, false);
      throw new InterruptedException(
          "Unable to start AWS RDS Cluster & Instances after waiting for 30 minutes");
    }
  }

  /**
   * Creates an RDS multi-az cluster based on the passed in details. After the cluster is created, this method will wait
   * until it is available, adds the current IP address to the default security group, and create a database with the
   * given name within the cluster.
   *
   * @param username      the master username for access to the database
   * @param password      the master password for access to the database
   * @param dbName        the database to create within the cluster
   * @param identifier    the cluster identifier
   * @param region        the region that the cluster should be created in
   * @param engine        the engine to use, refer to
   *                      <a href="https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/rds/model/CreateDbClusterRequest.Builder.html#engine(java.lang.String)">CreateDbClusterRequest.engine</a>
   * @param instanceClass the instance class, refer to
   *                      <a href="https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/Concepts.DBInstanceClass.Support.html">Supported instance classes</a>
   * @param version       the database engine's version
   * @throws InterruptedException when clusters have not started after 30 minutes
   */
  public void createMultiAzCluster(String username,
      String password,
      String dbName,
      String identifier,
      String region,
      String engine,
      String instanceClass,
      String version)
      throws InterruptedException {
    CreateDbClusterRequest.Builder clusterBuilder =
        CreateDbClusterRequest.builder()
            .dbClusterIdentifier(identifier)
            .publiclyAccessible(true)
            .databaseName(dbName)
            .masterUsername(username)
            .masterUserPassword(password)
            .sourceRegion(region)
            .engine(engine)
            .engineVersion(version)
            .enablePerformanceInsights(false)
            .backupRetentionPeriod(1)
            .storageEncrypted(true)
            .tags(this.getTag())
            .allocatedStorage(DEFAULT_ALLOCATED_STORAGE)
            .dbClusterInstanceClass(instanceClass)
            .storageType(DEFAULT_STORAGE_TYPE)
            .iops(DEFAULT_IOPS);

    rdsClient.createDBCluster(clusterBuilder.build());

    // For multi-AZ deployments, the cluster instances are created automatically. Wait for all instances to be up.
    final RdsWaiter waiter = rdsClient.waiter();
    WaiterResponse<DescribeDbInstancesResponse> waiterResponse =
        waiter.waitUntilDBInstanceAvailable(
            (requestBuilder) ->
                requestBuilder.filters(
                    Filter.builder().name("db-cluster-id").values(identifier).build()),
            (configurationBuilder) -> configurationBuilder.waitTimeout(Duration.ofMinutes(30)));

    if (waiterResponse.matched().exception().isPresent()) {
      deleteCluster(identifier, DatabaseEngineDeployment.RDS_MULTI_AZ_CLUSTER, false);
      throw new InterruptedException(
          "Unable to start AWS RDS Cluster & Instances after waiting for 30 minutes");
    }
  }

  public List<DBInstance> getDBInstances(String clusterId) {
    final DescribeDbInstancesResponse dbInstancesResult =
        rdsClient.describeDBInstances(
            (builder) ->
                builder.filters(Filter.builder().name("db-cluster-id").values(clusterId).build()));
    return dbInstancesResult.dbInstances();
  }

  public void createCustomClusterParameterGroup(
      String groupName, String engine, String engineVersion, DatabaseEngine databaseEngine) {
    CreateDbClusterParameterGroupResponse response = rdsClient.createDBClusterParameterGroup(
                CreateDbClusterParameterGroupRequest.builder()
                .dbClusterParameterGroupName(groupName)
                .description("Test custom cluster parameter group for BGD.")
                .dbParameterGroupFamily(this.getAuroraParameterGroupFamily(engine, engineVersion))
                .tags(this.getTag())
                .build());

    if (!response.sdkHttpResponse().isSuccessful()) {
      throw new RuntimeException("Error creating custom cluster parameter group. " + response.sdkHttpResponse());
    }

    ModifyDbClusterParameterGroupResponse response2;
    switch (databaseEngine) {
      case MYSQL:
        response2 = rdsClient.modifyDBClusterParameterGroup(
            ModifyDbClusterParameterGroupRequest.builder()
                .dbClusterParameterGroupName(groupName)
                .parameters(Parameter.builder()
                    .parameterName("binlog_format")
                    .parameterValue("ROW")
                    .applyMethod(ApplyMethod.PENDING_REBOOT)
                    .build())
                .build());
        break;
      case PG:
        response2 = rdsClient.modifyDBClusterParameterGroup(
            ModifyDbClusterParameterGroupRequest.builder()
                .dbClusterParameterGroupName(groupName)
                .parameters(Parameter.builder()
                    .parameterName("rds.logical_replication")
                    .parameterValue("true")
                    .applyMethod(ApplyMethod.PENDING_REBOOT)
                    .build())
                .build());
        break;
      default:
        throw new UnsupportedOperationException(databaseEngine.toString());
    }

    if (!response2.sdkHttpResponse().isSuccessful()) {
      throw new RuntimeException("Error updating parameter. " + response2.sdkHttpResponse());
    }
  }

  public void deleteCustomClusterParameterGroup(String groupName) {
    rdsClient.deleteDBClusterParameterGroup(
        DeleteDbClusterParameterGroupRequest.builder()
            .dbClusterParameterGroupName(groupName)
            .build()
    );
  }

  /**
   * Gets the public IP address for the current machine.
   *
   * @return the public IP address for the current machine
   * @throws UnknownHostException when checkip.amazonaws.com isn't available
   */
  public String getPublicIPAddress() throws UnknownHostException {
    String ip;
    try {
      URL ipChecker = new URL("https://checkip.amazonaws.com");
      BufferedReader reader = new BufferedReader(new InputStreamReader(ipChecker.openStream()));
      ip = reader.readLine();
    } catch (Exception e) {
      throw new UnknownHostException("Unable to get IP");
    }
    return ip;
  }

  /**
   * Adds the given IP address to the default security group for RDS access.
   *
   * @param ipAddress the IP address to add to the default security group
   * @return true when this call added both rules
   */
  public boolean ec2AuthorizeIP(String ipAddress) {
    if (StringUtils.isNullOrEmpty(ipAddress)) {
      return false;
    }

    boolean addedEveryRule = true;
    final String description = "Test run at " + Instant.now();
    for (int port : TEST_DATABASE_PORTS) {
      try {
        IpRange ipRange = IpRange.builder()
            .cidrIp(ipAddress + "/32")
            .description(description)
            .build();
        IpPermission ipPermission = IpPermission.builder()
            .ipRanges(ipRange)
            .ipProtocol("tcp")
            .fromPort(port)
            .toPort(port)
            .build();
        ec2Client.authorizeSecurityGroupIngress(
            (builder) -> builder.groupName(DEFAULT_SECURITY_GROUP).ipPermissions(ipPermission));
      } catch (Ec2Exception exception) {
        if (!DUPLICATE_IP_ERROR_CODE.equalsIgnoreCase(exception.awsErrorDetails().errorCode())) {
          throw exception;
        }
        addedEveryRule = false;
      }
    }
    return addedEveryRule;
  }

  /**
   * Removes the given IP address from the default security group.
   *
   * @param ipAddress the IP address to remove from the default security group.
   */
  public void ec2DeauthorizesIP(String ipAddress) {
    if (StringUtils.isNullOrEmpty(ipAddress)) {
      return;
    }
    for (int port : TEST_DATABASE_PORTS) {
      try {
        ec2Client.revokeSecurityGroupIngress(
            (builder) ->
                builder
                    .groupName(DEFAULT_SECURITY_GROUP)
                    .cidrIp(ipAddress + "/32")
                    .ipProtocol("tcp")
                    .fromPort(port)
                    .toPort(port));
      } catch (Ec2Exception exception) {
        // Best effort: the rule may already be gone or the call may lack permission.
      }
    }
  }

  /**
   * Deletes the specified cluster and removes the current IP address from the default security group.
   *
   * @param identifier the cluster identifier for the cluster to delete
   * @param deployment the engine deployment for the cluster to delete
   * @param waitForCompletion if true, wait for cluster completely deleted
   */
  public void deleteCluster(String identifier, DatabaseEngineDeployment deployment, boolean waitForCompletion) {
    switch (deployment) {
      case AURORA:
        this.deleteAuroraCluster(identifier, waitForCompletion);
        break;
      case RDS_MULTI_AZ_CLUSTER:
        this.deleteMultiAzCluster(identifier, waitForCompletion);
        break;
      default:
        throw new UnsupportedOperationException(deployment.toString());
    }
  }

  /**
   * Deletes the specified Aurora cluster and removes the current IP address from the default security group.
   *
   * @param identifier the cluster identifier for the cluster to delete
   * @param waitForCompletion if true, wait for cluster completely deleted
   */
  public void deleteAuroraCluster(String identifier, boolean waitForCompletion) {
    if (StringUtils.isNullOrEmpty(identifier)) {
      LOGGER.warning("Skipped deleting an Aurora cluster: no identifier.");
      return;
    }
    DBCluster dbCluster = getDBCluster(identifier);
    if (dbCluster == null) {
      return;
    }
    if (!identifier.equalsIgnoreCase(dbCluster.dbClusterIdentifier())) {
      LOGGER.warning("Skipped deleting Aurora cluster " + identifier
          + ": the lookup returned cluster " + dbCluster.dbClusterIdentifier() + ".");
      return;
    }
    List<DBClusterMember> members = dbCluster.dbClusterMembers();

    // Tear down instances
    for (DBClusterMember member : members) {
      try {
        rdsClient.deleteDBInstance(
            DeleteDbInstanceRequest.builder()
                .dbInstanceIdentifier(member.dbInstanceIdentifier())
                .skipFinalSnapshot(true)
                .build());
      } catch (Exception ex) {
        LOGGER.finest("Error deleting instance '"
            + member.dbInstanceIdentifier() + "' of Aurora cluster: " + ex.getMessage());
        // Ignore this error and continue with other instances
      }
    }

    // Tear down cluster
    int remainingAttempts = 5;
    while (--remainingAttempts > 0) {
      try {
        DeleteDbClusterResponse response = rdsClient.deleteDBCluster(
            (builder -> builder.skipFinalSnapshot(true).dbClusterIdentifier(identifier)));
        if (response.sdkHttpResponse().isSuccessful()) {
          break;
        }
        TimeUnit.SECONDS.sleep(30);

      } catch (DbClusterNotFoundException ex) {
        // ignore
        return;
      } catch (InvalidDbClusterStateException ex) {
        throw new RuntimeException("Error deleting db cluster " + identifier, ex);
      } catch (Exception ex) {
        LOGGER.warning("Error deleting db cluster " + identifier + ": " + ex);
        return;
      }
    }

    if (waitForCompletion) {
      final RdsWaiter waiter = rdsClient.waiter();
      WaiterResponse<DescribeDbClustersResponse> waiterResponse =
          waiter.waitUntilDBClusterDeleted(
              (requestBuilder) ->
                  requestBuilder.filters(
                      Filter.builder().name("db-cluster-id").values(identifier).build()),
              (configurationBuilder) -> configurationBuilder.waitTimeout(Duration.ofMinutes(60)));

      if (waiterResponse.matched().exception().isPresent()) {
        throw new RuntimeException(
            "Unable to delete AWS Aurora Cluster after waiting for 60 minutes");
      }
    }
  }

  /**
   * Deletes the specified multi-az cluster and removes the current IP address from the default security group.
   *
   * @param identifier the cluster identifier for the cluster to delete
   * @param waitForCompletion if true, wait for cluster completely deleted
   */
  public void deleteMultiAzCluster(String identifier, boolean waitForCompletion) {
    if (StringUtils.isNullOrEmpty(identifier)) {
      LOGGER.warning("Skipped deleting a Multi-AZ cluster: no identifier.");
      return;
    }
    // Tear down cluster
    int remainingAttempts = 5;
    while (--remainingAttempts > 0) {
      try {
        DeleteDbClusterResponse response = rdsClient.deleteDBCluster(
            (builder -> builder.skipFinalSnapshot(true).dbClusterIdentifier(identifier)));
        if (response.sdkHttpResponse().isSuccessful()) {
          break;
        }
        TimeUnit.SECONDS.sleep(30);

      } catch (DbClusterNotFoundException ex) {
        // ignore
        return;
      } catch (Exception ex) {
        LOGGER.warning("Error deleting db cluster " + identifier + ": " + ex);
        return;
      }
    }

    if (waitForCompletion) {
      final RdsWaiter waiter = rdsClient.waiter();
      WaiterResponse<DescribeDbClustersResponse> waiterResponse =
          waiter.waitUntilDBClusterDeleted(
              (requestBuilder) ->
                  requestBuilder.filters(
                      Filter.builder().name("db-cluster-id").values(identifier).build()),
              (configurationBuilder) -> configurationBuilder.waitTimeout(Duration.ofMinutes(60)));

      if (waiterResponse.matched().exception().isPresent()) {
        throw new RuntimeException(
            "Unable to delete RDS MultiAz Cluster after waiting for 60 minutes");
      }
    }
  }

  public void deleteMultiAzInstance(final String identifier, boolean waitForCompletion) {
    if (StringUtils.isNullOrEmpty(identifier)) {
      LOGGER.warning("Skipped deleting a Multi-AZ instance: no identifier.");
      return;
    }
    // Tear down MultiAz Instance
    int remainingAttempts = 5;
    while (--remainingAttempts > 0) {
      try {
        DeleteDbInstanceResponse response = rdsClient.deleteDBInstance(
            builder -> builder.skipFinalSnapshot(true).dbInstanceIdentifier(identifier).build());
        if (response.sdkHttpResponse().isSuccessful()) {
          break;
        }
        TimeUnit.SECONDS.sleep(30);

      } catch (InvalidDbInstanceStateException invalidDbInstanceStateException) {
        // Instance is already being deleted.
        // ignore it
        LOGGER.finest("MultiAz Instance " + identifier + " is already being deleted. "
            + invalidDbInstanceStateException);
        break;
      } catch (DbInstanceNotFoundException ex) {
        // ignore
        LOGGER.warning("Error deleting db MultiAz Instance " + identifier + ". Instance not found: " + ex);
        break;
      } catch (Exception ex) {
        LOGGER.warning("Error deleting db MultiAz Instance " + identifier + ": " + ex);
      }
    }

    if (waitForCompletion) {
      final RdsWaiter waiter = rdsClient.waiter();
      WaiterResponse<DescribeDbInstancesResponse> waiterResponse =
          waiter.waitUntilDBInstanceDeleted(
              (requestBuilder) ->
                  requestBuilder.filters(
                      Filter.builder().name("db-instance-id").values(identifier).build()),
              (configurationBuilder) -> configurationBuilder.waitTimeout(Duration.ofMinutes(60)));

      if (waiterResponse.matched().exception().isPresent()) {
        throw new RuntimeException(
            "Unable to delete RDS MultiAz Instance after waiting for 60 minutes");
      }
    }
  }

  public void promoteClusterToStandalone(String clusterArn) {
    if (StringUtils.isNullOrEmpty(clusterArn)) {
      return;
    }

    DBCluster clusterInfo = getClusterByArn(clusterArn);

    if (clusterInfo == null || StringUtils.isNullOrEmpty(clusterInfo.replicationSourceIdentifier())) {
      return;
    }

    PromoteReadReplicaDbClusterResponse response = rdsClient.promoteReadReplicaDBCluster(
        PromoteReadReplicaDbClusterRequest.builder().dbClusterIdentifier(clusterInfo.dbClusterIdentifier()).build());
    if (!response.sdkHttpResponse().isSuccessful()) {
      LOGGER.warning("Error promoting DB cluster to standalone cluster: "
          + response.sdkHttpResponse().statusCode()
          + " "
          + response.sdkHttpResponse().statusText().orElse("<null>"));
    }
  }

  public void promoteInstanceToStandalone(String instanceArn) {
    if (StringUtils.isNullOrEmpty(instanceArn)) {
      return;
    }

    DBInstance instanceInfo = getRdsInstanceInfoByArn(instanceArn);

    if (instanceInfo == null || StringUtils.isNullOrEmpty(instanceInfo.readReplicaSourceDBInstanceIdentifier())) {
      return;
    }

    PromoteReadReplicaResponse response = rdsClient.promoteReadReplica(
        PromoteReadReplicaRequest.builder().dbInstanceIdentifier(instanceInfo.dbInstanceIdentifier()).build());
    if (!response.sdkHttpResponse().isSuccessful()) {
      LOGGER.warning("Error promoting DB instance to standalone instance: "
          + response.sdkHttpResponse().statusCode()
          + " "
          + response.sdkHttpResponse().statusText().orElse("<null>"));
    }
  }

  public boolean doesClusterExist(final String clusterId) {
    final DescribeDbClustersRequest request =
        DescribeDbClustersRequest.builder().dbClusterIdentifier(clusterId).build();
    try {
      rdsClient.describeDBClusters(request);
    } catch (DbClusterNotFoundException ex) {
      return false;
    }
    return true;
  }

  public boolean doesInstanceExist(final String instanceId) {
    final DescribeDbInstancesRequest request =
        DescribeDbInstancesRequest.builder().dbInstanceIdentifier(instanceId).build();
    try {
      DescribeDbInstancesResponse response = rdsClient.describeDBInstances(request);
      return response.sdkHttpResponse().isSuccessful();
    } catch (DbInstanceNotFoundException ex) {
      return false;
    }
  }

  public DBCluster getClusterInfo(final String clusterId) {
    final DescribeDbClustersRequest request =
        DescribeDbClustersRequest.builder().dbClusterIdentifier(clusterId).build();
    final DescribeDbClustersResponse response = rdsClient.describeDBClusters(request);
    if (!response.hasDbClusters()) {
      throw new RuntimeException("Cluster " + clusterId + " not found.");
    }

    return response.dbClusters().get(0);
  }

  public DBCluster getClusterByArn(final String clusterArn) {
    final DescribeDbClustersRequest request =
        DescribeDbClustersRequest.builder()
            .filters(Filter.builder().name("db-cluster-id").values(clusterArn).build())
            .build();
    final DescribeDbClustersResponse response = rdsClient.describeDBClusters(request);
    if (!response.hasDbClusters()) {
      return null;
    }

    return response.dbClusters().get(0);
  }

  public DBInstance getRdsInstanceInfo(final String instanceId) {
    final DescribeDbInstancesRequest request =
        DescribeDbInstancesRequest.builder().dbInstanceIdentifier(instanceId).build();
    final DescribeDbInstancesResponse response = rdsClient.describeDBInstances(request);
    if (!response.hasDbInstances()) {
      throw new RuntimeException("RDS Instance " + instanceId + " not found.");
    }

    return response.dbInstances().get(0);
  }

  public DBInstance getRdsInstanceInfoByArn(final String instanceArn) {
    final DescribeDbInstancesRequest request =
        DescribeDbInstancesRequest.builder().filters(
            Filter.builder().name("db-instance-id").values(instanceArn).build())
            .build();
    final DescribeDbInstancesResponse response = rdsClient.describeDBInstances(request);
    if (!response.hasDbInstances()) {
      return null;
    }

    return response.dbInstances().get(0);
  }

  public DatabaseEngine getClusterEngine(final DBCluster cluster) {
    switch (cluster.engine()) {
      case "aurora-postgresql":
      case "postgres":
        return DatabaseEngine.PG;
      case "aurora-mysql":
      case "mysql":
        return DatabaseEngine.MYSQL;
      default:
        throw new UnsupportedOperationException(cluster.engine());
    }
  }

  public String getDbInstanceClass(TestEnvironmentRequest request) {
    switch (request.getDatabaseEngineDeployment()) {
      case AURORA:
        return request.getFeatures().contains(TestEnvironmentFeatures.BLUE_GREEN_DEPLOYMENT)
            ? "db.r7g.2xlarge"
            : "db.r5.large";
      case RDS:
      case RDS_MULTI_AZ_INSTANCE:
      case RDS_MULTI_AZ_CLUSTER:
        return "db.m5d.large";
      default:
        throw new UnsupportedOperationException(request.getDatabaseEngineDeployment().toString());
    }
  }

  public DatabaseEngine getRdsInstanceEngine(final DBInstance instance) {
    switch (instance.engine()) {
      case "postgres":
        return DatabaseEngine.PG;
      case "mysql":
        return DatabaseEngine.MYSQL;
      default:
        throw new UnsupportedOperationException(instance.engine());
    }
  }

  public String getAuroraParameterGroupFamily(String engine, String engineVersion) {
    final String family = queryParameterGroupFamily(engine, engineVersion);
    if (!StringUtils.isNullOrEmpty(family)) {
      return family;
    }
    switch (engine) {
      case "aurora-postgresql":
        if (StringUtils.isNullOrEmpty(engineVersion)) {
          return "aurora-postgresql16";
        }
        // The PostgreSQL families are named after the major version, for example "aurora-postgresql17".
        return "aurora-postgresql" + engineVersion.split("\\.")[0];
      case "aurora-mysql":
        if (StringUtils.isNullOrEmpty(engineVersion) || engineVersion.contains("8.0")) {
          return "aurora-mysql8.0";
        }
        return "aurora-mysql5.7";
      default:
        throw new UnsupportedOperationException(engine);
    }
  }

  /**
   * Asks RDS for the parameter group family of an engine version, or returns null when the version is
   * empty or the family cannot be determined.
   */
  private @Nullable String queryParameterGroupFamily(String engine, String engineVersion) {
    if (StringUtils.isNullOrEmpty(engineVersion)) {
      return null;
    }
    try {
      final DescribeDbEngineVersionsResponse response = rdsClient.describeDBEngineVersions(
          DescribeDbEngineVersionsRequest.builder().engine(engine).engineVersion(engineVersion).build());
      return response.dbEngineVersions().stream()
          .map(DBEngineVersion::dbParameterGroupFamily)
          .filter(family -> !StringUtils.isNullOrEmpty(family))
          .findFirst()
          .orElse(null);
    } catch (Exception ex) {
      LOGGER.finest(String.format(
          "Could not query the parameter group family of %s %s: %s", engine, engineVersion, ex.getMessage()));
      return null;
    }
  }

  public List<TestInstanceInfo> getTestInstancesInfo(final String clusterId) {
    List<DBInstance> dbInstances = getDBInstances(clusterId);
    List<TestInstanceInfo> instancesInfo = new ArrayList<>();
    for (DBInstance dbInstance : dbInstances) {
      instancesInfo.add(
          new TestInstanceInfo(
              dbInstance.dbInstanceIdentifier(),
              dbInstance.endpoint().address(),
              dbInstance.endpoint().port()));
    }

    return instancesInfo;
  }

  public void waitUntilClusterHasRightState(String clusterId) throws InterruptedException {
    waitUntilClusterHasRightState(clusterId, "available");
  }

  public void waitUntilClusterHasRightState(String clusterId, String... allowedStatuses) throws InterruptedException {
    String status = getDBCluster(clusterId).status();
    LOGGER.finest("Cluster status: " + status + ", waiting for status: " + String.join(", ", allowedStatuses));
    final Set<String> allowedStatusSet = Arrays.stream(allowedStatuses)
        .map(String::toLowerCase)
        .collect(Collectors.toSet());
    final long waitTillNanoTime = System.nanoTime() + TimeUnit.MINUTES.toNanos(15);
    while (!allowedStatusSet.contains(status.toLowerCase()) && waitTillNanoTime > System.nanoTime()) {
      TimeUnit.MILLISECONDS.sleep(1000);
      String tmpStatus = getDBCluster(clusterId).status();
      if (!tmpStatus.equalsIgnoreCase(status)) {
        LOGGER.finest("Cluster status (waiting): " + tmpStatus);
      }
      status = tmpStatus;
    }
    LOGGER.finest("Cluster status (after wait): " + status);
  }

  public DBCluster getDBCluster(String clusterId) {
    DescribeDbClustersResponse dbClustersResult = null;
    int remainingTries = 5;
    while (remainingTries-- > 0) {
      try {
        dbClustersResult = rdsClient.describeDBClusters((builder) -> builder.dbClusterIdentifier(clusterId));
        break;
      } catch (DbClusterNotFoundException ex) {
        return null;
      } catch (SdkClientException sdkClientException) {
        if (remainingTries == 0) {
          throw sdkClientException;
        }
      }
    }

    if (dbClustersResult == null) {
      fail("Unable to get DB cluster info for cluster with ID " + clusterId);
    }

    final List<DBCluster> dbClusterList = dbClustersResult.dbClusters();
    return dbClusterList.get(0);
  }

  public DBInstance getDBInstance(String instanceId) {
    DescribeDbInstancesResponse dbInstanceResult = null;
    int remainingTries = 5;
    while (remainingTries-- > 0) {
      try {
        dbInstanceResult = rdsClient.describeDBInstances((builder) -> builder.dbInstanceIdentifier(instanceId));
        break;
      } catch (SdkClientException sdkClientException) {
        if (remainingTries == 0) {
          throw sdkClientException;
        }

        try {
          TimeUnit.SECONDS.sleep(30);
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(ex);
        }
      }
    }

    if (dbInstanceResult == null) {
      fail("Unable to get DB instance info for instance with ID " + instanceId);
    }

    final List<DBInstance> dbClusterList = dbInstanceResult.dbInstances();
    return dbClusterList.get(0);
  }

  public void waitUntilInstanceHasRightState(String instanceId, String... allowedStatuses) throws InterruptedException {

    String status = getDBInstance(instanceId).dbInstanceStatus();
    LOGGER.finest("Instance " + instanceId + " status: " + status
        + ", waiting for status: " + String.join(", ", allowedStatuses));
    final Set<String> allowedStatusSet = Arrays.stream(allowedStatuses)
        .map(String::toLowerCase)
        .collect(Collectors.toSet());
    final long waitTillNanoTime = System.nanoTime() + TimeUnit.MINUTES.toNanos(15);
    while (!allowedStatusSet.contains(status.toLowerCase()) && waitTillNanoTime > System.nanoTime()) {
      TimeUnit.MILLISECONDS.sleep(1000);
      String tmpStatus = getDBInstance(instanceId).dbInstanceStatus();
      if (!tmpStatus.equalsIgnoreCase(status)) {
        LOGGER.finest("Instance " + instanceId + " status (waiting): " + tmpStatus);
      }
      status = tmpStatus;
    }
    LOGGER.finest("Instance " + instanceId + " status (after wait): " + status);
  }

  public void addAuroraAwsIamUser(
      DatabaseEngine databaseEngine,
      String connectionUrl,
      String userName,
      String password,
      String dbUser,
      String databaseName,
      boolean useRdsTools)
      throws SQLException {

    try (final Connection conn = DriverManager.getConnection(connectionUrl, userName, password);
        final Statement stmt = conn.createStatement()) {

      switch (databaseEngine) {
        case MYSQL:
          stmt.execute("DROP USER IF EXISTS " + dbUser + ";");
          stmt.execute(
              "CREATE USER " + dbUser + " IDENTIFIED WITH AWSAuthenticationPlugin AS 'RDS';");
          if (!StringUtils.isNullOrEmpty(databaseName)) {
            stmt.execute("GRANT ALL PRIVILEGES ON " + databaseName + ".* TO '" + dbUser + "'@'%';");
          } else {
            stmt.execute("GRANT ALL PRIVILEGES ON `%`.* TO '" + dbUser + "'@'%';");
          }

          // BG switchover status needs it.
          stmt.execute("GRANT SELECT ON mysql.* TO '" + dbUser + "'@'%';");
          break;
        case PG:
          stmt.execute("DROP USER IF EXISTS " + dbUser + ";");
          stmt.execute("CREATE USER " + dbUser + ";");
          stmt.execute("GRANT rds_iam TO " + dbUser + ";");
          if (!StringUtils.isNullOrEmpty(databaseName)) {
            stmt.execute("GRANT ALL PRIVILEGES ON DATABASE " + databaseName + " TO " + dbUser + ";");
          }

          if (useRdsTools) {
            // BG switchover status needs it.
            stmt.execute("GRANT USAGE ON SCHEMA rds_tools TO " + dbUser + ";");
            stmt.execute("GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA rds_tools TO " + dbUser + ";");
          }
          break;
        default:
          throw new UnsupportedOperationException(databaseEngine.toString());
      }
    }
  }

  public List<String> getEngineVersions(String engine) {
    final List<String> res = new ArrayList<>();
    final DescribeDbEngineVersionsResponse versions = rdsClient.describeDBEngineVersions(
        DescribeDbEngineVersionsRequest.builder().engine(engine).build()
    );
    for (DBEngineVersion version : versions.dbEngineVersions()) {
      if (version.engineVersion().contains("limitless")) {
        // Skip limitless engine version until limitless support is complete.
        continue;
      }
      res.add(version.engineVersion());
    }
    return res;
  }

  public String getLatestVersion(String engine) {
    return getEngineVersions(engine).stream()
        .filter(version -> !version.contains("limitless"))
        .max(Comparator.naturalOrder())
        .orElse(null);
  }

  public String getDefaultVersion(String engine) {
    final DescribeDbEngineVersionsResponse versions = rdsClient.describeDBEngineVersions(
        DescribeDbEngineVersionsRequest.builder().defaultOnly(true).engine(engine).build()
    );
    if (!versions.dbEngineVersions().isEmpty()) {
      return versions.dbEngineVersions().get(0).engineVersion();
    }
    throw new RuntimeException("Failed to find default version");
  }

  public String createBlueGreenDeployment(String name, String sourceArn) {

    final String blueGreenName = "bgd-" + name;

    CreateBlueGreenDeploymentResponse response = null;
    int count = 10;
    while (response == null && count-- > 0) {
      try {
        response = rdsClient.createBlueGreenDeployment(
            CreateBlueGreenDeploymentRequest.builder()
                .blueGreenDeploymentName(blueGreenName)
                .source(sourceArn)
                .tags(this.getTag())
                .build());
      } catch (RdsException ex) {
        if (ex.statusCode() != 500 || count == 0) {
          throw ex;
        }

        LOGGER.finest("Can't send createBlueGreenDeployment request. Wait 1min and try again.");

        try {
          TimeUnit.MINUTES.sleep(1);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new RuntimeException(e);
        }
      }
    }

    if (response == null) {
      throw new RuntimeException("Can't send createBlueGreenDeployment request.");
    }

    if (!response.sdkHttpResponse().isSuccessful()) {
      LOGGER.finest(String.format("createBlueGreenDeployment response: %d, %s",
          response.sdkHttpResponse().statusCode(),
          response.sdkHttpResponse().statusText()));
      throw new RuntimeException(response.sdkHttpResponse().statusText().orElse("Unspecified error."));
    } else {
      LOGGER.finest("createBlueGreenDeployment request is sent");
    }

    String blueGreenId = response.blueGreenDeployment().blueGreenDeploymentIdentifier();

    BlueGreenDeployment blueGreenDeployment = getBlueGreenDeployment(blueGreenId);
    long end = System.nanoTime() + TimeUnit.MINUTES.toNanos(240);
    while ((blueGreenDeployment == null || !blueGreenDeployment.status().equalsIgnoreCase("available"))
        && System.nanoTime() < end) {
      try {
        TimeUnit.SECONDS.sleep(60);
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
      blueGreenDeployment = getBlueGreenDeployment(blueGreenId);
    }

    if (blueGreenDeployment == null || !blueGreenDeployment.status().equalsIgnoreCase("available")) {
      throw new RuntimeException("BlueGreen Deployment " + blueGreenId + " isn't available.");
    }

    return blueGreenId;
  }

  /** Waits until a switchover in flight has settled, so the deployment can be deleted. */
  public void waitUntilBlueGreenDeploymentSettled(String blueGreenId) {
    waitUntilBlueGreenDeploymentHasRightState(
        blueGreenId, "available", "switchover_completed", "switchover_failed", "invalid_configuration");
  }

  public void waitUntilBlueGreenDeploymentHasRightState(String blueGreenId, String... allowedStatuses) {

    BlueGreenDeployment deployment = getBlueGreenDeployment(blueGreenId);
    if (deployment == null) {
      LOGGER.finest("BGD " + blueGreenId + " not found.");
      return;
    }
    String status = deployment.status();
    LOGGER.finest("BGD status: " + status + ", waiting for status: " + String.join(", ", allowedStatuses));
    final Set<String> allowedStatusSet = Arrays.stream(allowedStatuses)
        .map(String::toLowerCase)
        .collect(Collectors.toSet());
    final long waitTillNanoTime = System.nanoTime() + TimeUnit.MINUTES.toNanos(15);
    while (!allowedStatusSet.contains(status.toLowerCase()) && waitTillNanoTime > System.nanoTime()) {
      try {
        TimeUnit.MILLISECONDS.sleep(1000);
      } catch (InterruptedException ex) {
        throw new RuntimeException(ex);
      }
      deployment = getBlueGreenDeployment(blueGreenId);
      if (deployment == null) {
        LOGGER.finest("BGD " + blueGreenId + " not found.");
        return;
      }
      String tmpStatus = deployment.status();
      if (!tmpStatus.equalsIgnoreCase(status)) {
        LOGGER.finest("BGD status (waiting): " + tmpStatus);
      }
      status = tmpStatus;
    }
    LOGGER.finest("BGD status (after wait): " + status);

    if (!allowedStatusSet.contains(status.toLowerCase())) {
      throw new RuntimeException("BlueGreen Deployment " + blueGreenId + " has wrong status.");
    }
  }

  public boolean doesBlueGreenDeploymentExist(String blueGreenId) {
    try {
      DescribeBlueGreenDeploymentsResponse response = rdsClient.describeBlueGreenDeployments(
          builder -> builder.blueGreenDeploymentIdentifier(blueGreenId));
      return response.blueGreenDeployments() != null && !response.blueGreenDeployments().isEmpty();
    } catch (BlueGreenDeploymentNotFoundException ex) {
      LOGGER.finest("blueGreenDeployments not found");
      return false;
    }
  }

  public BlueGreenDeployment getBlueGreenDeployment(String blueGreenId) {
    try {
      DescribeBlueGreenDeploymentsResponse response = rdsClient.describeBlueGreenDeployments(
          builder -> builder.blueGreenDeploymentIdentifier(blueGreenId));
      if (response.hasBlueGreenDeployments()) {
        return response.blueGreenDeployments().get(0);
      }
      return null;
    } catch (BlueGreenDeploymentNotFoundException ex) {
      return null;
    }
  }

  public BlueGreenDeployment getBlueGreenDeploymentBySource(String sourceArn) {
    try {
      DescribeBlueGreenDeploymentsResponse response = rdsClient.describeBlueGreenDeployments(
          builder -> builder.filters(f -> f.name("source").values(sourceArn)));
      if (!response.blueGreenDeployments().isEmpty()) {
        return response.blueGreenDeployments().get(0);
      }
      return null;
    } catch (BlueGreenDeploymentNotFoundException ex) {
      return null;
    }
  }

  public void deleteBlueGreenDeployment(String blueGreenId, boolean waitForCompletion) {
    if (StringUtils.isNullOrEmpty(blueGreenId)) {
      LOGGER.warning("Skipped deleting a Blue/Green deployment: no identifier.");
      return;
    }

    if (!doesBlueGreenDeploymentExist(blueGreenId)) {
      return;
    }

    waitUntilBlueGreenDeploymentSettled(blueGreenId);

    DeleteBlueGreenDeploymentResponse response = rdsClient.deleteBlueGreenDeployment(
        DeleteBlueGreenDeploymentRequest.builder()
            .blueGreenDeploymentIdentifier(blueGreenId)
            .build());

    if (!response.sdkHttpResponse().isSuccessful()) {
      LOGGER.finest(String.format("deleteBlueGreenDeployment response: %d, %s",
          response.sdkHttpResponse().statusCode(),
          response.sdkHttpResponse().statusText()));
      throw new RuntimeException(response.sdkHttpResponse().statusText().orElse("Unspecified error."));
    } else {
      LOGGER.finest("deleteBlueGreenDeployment request is sent");
    }

    if (waitForCompletion) {
      long endTimeNano = System.nanoTime() + TimeUnit.MINUTES.toNanos(120);
      while (doesBlueGreenDeploymentExist(blueGreenId) && endTimeNano > System.nanoTime()) {
        try {
          TimeUnit.MINUTES.sleep(1);
        } catch (InterruptedException ex) {
          Thread.currentThread().interrupt();
          return;
        }
      }

      if (doesBlueGreenDeploymentExist(blueGreenId)) {
        throw new RuntimeException(
            "Unable to delete Blue/Green Deployment after waiting for 120 minutes");
      }
    }
  }

  public void testClustersCleanUp(boolean dryRun) {
    try {
      int staleCount = 0;
      DescribeDbClustersResponse describeDbClustersResponse = rdsClient.describeDBClusters();
      for (DBCluster dbCluster : describeDbClustersResponse.dbClusters()) {
        if (!dbCluster.dbClusterIdentifier().startsWith("test-")) {
          continue;
        }
        if (!"available".equalsIgnoreCase(dbCluster.status())
            && !"rebooting".equalsIgnoreCase(dbCluster.status())) {
          continue;
        }
        if (dbCluster.clusterCreateTime().plus(CLEANUP_AGE_HOURS, ChronoUnit.HOURS).isAfter(Instant.now())) {
          continue;
        }

        if (dbCluster.engine().startsWith("aurora-")) {
          if (dbCluster.dbClusterMembers().isEmpty()) {
            staleCount++;
            if (dryRun) {
              LOGGER.info("Sweep dry run: would delete cluster " + dbCluster.dbClusterIdentifier());
              continue;
            }
            LOGGER.finest("Deleting cluster " + dbCluster.dbClusterIdentifier());
            try {
              rdsClient.deleteDBCluster(builder -> builder
                  .dbClusterIdentifier(dbCluster.dbClusterIdentifier())
                  .skipFinalSnapshot(true)
                  .build());
            } catch (Exception ex) {
              LOGGER.warning(ex.getMessage());
            }
          } else {
            for (DBClusterMember dbClusterMember : dbCluster.dbClusterMembers()) {
              if (!dbClusterMember.dbInstanceIdentifier().startsWith("test-")) {
                continue;
              }
              staleCount++;
              if (dryRun) {
                LOGGER.info("Sweep dry run: would delete instance " + dbClusterMember.dbInstanceIdentifier());
                continue;
              }
              LOGGER.finest("Deleting instance " + dbClusterMember.dbInstanceIdentifier());
              try {
                rdsClient.deleteDBInstance(builder -> builder
                    .dbInstanceIdentifier(dbClusterMember.dbInstanceIdentifier())
                    .skipFinalSnapshot(true)
                    .build());
              } catch (Exception ex) {
                LOGGER.warning(ex.getMessage());
              }
            }
          }
        } else {
          staleCount++;
          if (dryRun) {
            LOGGER.info("Sweep dry run: would delete cluster " + dbCluster.dbClusterIdentifier());
            continue;
          }
          LOGGER.finest("Deleting cluster " + dbCluster.dbClusterIdentifier());
          try {
            rdsClient.deleteDBCluster(builder -> builder
                .dbClusterIdentifier(dbCluster.dbClusterIdentifier())
                .skipFinalSnapshot(true)
                .build());
          } catch (Exception ex) {
            LOGGER.warning(ex.getMessage());
          }
        }
      }
      LOGGER.info("Sweep summary: cluster stale=" + staleCount + " dryRun=" + dryRun);
    } catch (Exception ex) {
      LOGGER.warning(ex.getMessage());
    }
  }

  public void testBlueGreenDeploymentsCleanUp(boolean dryRun) {
    try {
      int staleCount = 0;
      DescribeBlueGreenDeploymentsResponse response = rdsClient.describeBlueGreenDeployments(SdkBuilder::build);
      for (BlueGreenDeployment bgd : response.blueGreenDeployments()) {
        if (!bgd.blueGreenDeploymentName().startsWith("bgd-test-")) {
          continue;
        }
        if (!"available".equalsIgnoreCase(bgd.status())
            && !"switchover_completed".equalsIgnoreCase(bgd.status())
            && !"invalid_configuration".equalsIgnoreCase(bgd.status())) {
          continue;
        }
        if (bgd.createTime() != null
            && bgd.createTime().plus(CLEANUP_AGE_HOURS, ChronoUnit.HOURS).isAfter(Instant.now())) {
          continue;
        }

        staleCount++;
        if (dryRun) {
          LOGGER.info("Sweep dry run: would delete blue-green-deployment " + bgd.blueGreenDeploymentName()
              + " (" + bgd.blueGreenDeploymentIdentifier() + ")");
          continue;
        }
        LOGGER.finest("Deleting blue/green deployment " + bgd.blueGreenDeploymentName());
        try {
          rdsClient.deleteBlueGreenDeployment(
              DeleteBlueGreenDeploymentRequest.builder()
                  .blueGreenDeploymentIdentifier(bgd.blueGreenDeploymentIdentifier())
                  .build());
        } catch (Exception ex) {
          LOGGER.warning(ex.getMessage());
        }
      }
      LOGGER.info("Sweep summary: blue-green-deployment stale=" + staleCount + " dryRun=" + dryRun);
    } catch (Exception ex) {
      LOGGER.warning(ex.getMessage());
    }
  }

  public void testInstancesCleanUp(boolean dryRun) {
    try {
      int staleCount = 0;
      DescribeDbInstancesResponse describeDbInstancesResponse = rdsClient.describeDBInstances();
      for (DBInstance dbInstance : describeDbInstancesResponse.dbInstances()) {
        if (!dbInstance.dbInstanceIdentifier().startsWith("test-")) {
          continue;
        }
        if (!"available".equalsIgnoreCase(dbInstance.dbInstanceStatus())) {
          continue;
        }
        if (dbInstance.instanceCreateTime() != null
            && dbInstance.instanceCreateTime().plus(CLEANUP_AGE_HOURS, ChronoUnit.HOURS).isAfter(Instant.now())) {
          continue;
        }

        staleCount++;
        if (dryRun) {
          LOGGER.info("Sweep dry run: would delete instance " + dbInstance.dbInstanceIdentifier());
          continue;
        }
        LOGGER.finest("Deleting instance " + dbInstance.dbInstanceIdentifier());
        try {
          rdsClient.deleteDBInstance(builder -> builder
              .dbInstanceIdentifier(dbInstance.dbInstanceIdentifier())
              .skipFinalSnapshot(true)
              .build());
        } catch (Exception ex) {
          LOGGER.warning(ex.getMessage());
        }
      }
      LOGGER.info("Sweep summary: instance stale=" + staleCount + " dryRun=" + dryRun);
    } catch (Exception ex) {
      LOGGER.warning(ex.getMessage());
    }
  }

  public void securityGroupRulesCleanUp(boolean dryRun) {
    try {
      int staleCount = 0;
      DescribeSecurityGroupsResponse groupResponse = ec2Client.describeSecurityGroups(
          DescribeSecurityGroupsRequest.builder().groupNames(DEFAULT_SECURITY_GROUP).build());

      if (groupResponse.securityGroups().isEmpty()) {
        return;
      }

      SecurityGroup defaultSecurityGroup = groupResponse.securityGroups().get(0);

      final software.amazon.awssdk.services.ec2.model.Filter groupIdFilter =
          software.amazon.awssdk.services.ec2.model.Filter.builder()
              .name("group-id")
              .values(defaultSecurityGroup.groupId())
              .build();
      DescribeSecurityGroupRulesResponse rulesResponse = ec2Client.describeSecurityGroupRules(
          DescribeSecurityGroupRulesRequest.builder().filters(groupIdFilter).build());

      for (SecurityGroupRule rule : rulesResponse.securityGroupRules()) {
        if (!rule.isEgress() && rule.description() != null && rule.description().startsWith("Test run at ")) {
          try {
            String instantStr = rule.description().replaceAll("Test run at ", "");
            Instant createdAt = Instant.parse(instantStr);
            if (createdAt.plus(CLEANUP_AGE_HOURS, ChronoUnit.HOURS).isAfter(Instant.now())) {
              continue;
            }

            staleCount++;
            if (dryRun) {
              LOGGER.info("Sweep dry run: would delete security-group-rule " + rule.securityGroupRuleId()
                  + " (" + rule.description() + ")");
              continue;
            }
            LOGGER.finest("Deleting security group rule: " + rule.securityGroupRuleId());
            try {
              ec2Client.revokeSecurityGroupIngress(
                  RevokeSecurityGroupIngressRequest.builder()
                      .groupId(rule.groupId())
                      .securityGroupRuleIds(rule.securityGroupRuleId())
                      .build());
            } catch (Exception ex) {
              LOGGER.warning("Error deleting security group rule: " + ex.getMessage());
            }

          } catch (Exception ex) {
            LOGGER.warning(ex.getMessage());
          }
        }
      }
      LOGGER.info("Sweep summary: security-group-rule stale=" + staleCount + " dryRun=" + dryRun);
    } catch (Exception ex) {
      LOGGER.warning(ex.getMessage());
    }
  }

  public void testClusterParameterGroupsCleanUp(boolean dryRun) {
    try {
      int staleCount = 0;
      Set<String> inUseParameterGroups = ConcurrentHashMap.newKeySet();
      try {
        DescribeDbClustersResponse describeDbClustersResponse = rdsClient.describeDBClusters();
        for (DBCluster dbCluster : describeDbClustersResponse.dbClusters()) {
          if (dbCluster.dbClusterParameterGroup() != null) {
            inUseParameterGroups.add(dbCluster.dbClusterParameterGroup());
          }
        }
      } catch (Exception ex) {
        // Without the in-use list every group looks unused.
        LOGGER.warning("Error listing clusters for parameter group cleanup, skipping it: " + ex.getMessage());
        return;
      }

      DescribeDbClusterParameterGroupsResponse response = rdsClient.describeDBClusterParameterGroups();
      for (DBClusterParameterGroup paramGroup : response.dbClusterParameterGroups()) {
        if (!paramGroup.dbClusterParameterGroupName().startsWith("test-")) {
          continue;
        }
        if (inUseParameterGroups.contains(paramGroup.dbClusterParameterGroupName())) {
          continue;
        }
        if (isRecentlyCreated(
            paramGroup.dbClusterParameterGroupArn(), paramGroup.dbClusterParameterGroupName())) {
          continue;
        }

        staleCount++;
        if (dryRun) {
          LOGGER.info("Sweep dry run: would delete cluster-parameter-group "
              + paramGroup.dbClusterParameterGroupName());
          continue;
        }
        LOGGER.finest("Deleting cluster parameter group " + paramGroup.dbClusterParameterGroupName());
        try {
          rdsClient.deleteDBClusterParameterGroup(builder -> builder
              .dbClusterParameterGroupName(paramGroup.dbClusterParameterGroupName())
              .build());
        } catch (Exception ex) {
          LOGGER.warning(ex.getMessage());
        }
      }
      LOGGER.info("Sweep summary: cluster-parameter-group stale=" + staleCount + " dryRun=" + dryRun);
    } catch (Exception ex) {
      LOGGER.warning(ex.getMessage());
    }
  }

  public void testDbParameterGroupsCleanUp(boolean dryRun) {
    try {
      int staleCount = 0;
      Set<String> inUseParameterGroups = ConcurrentHashMap.newKeySet();
      try {
        DescribeDbInstancesResponse describeDbInstancesResponse = rdsClient.describeDBInstances();
        for (DBInstance dbInstance : describeDbInstancesResponse.dbInstances()) {
          dbInstance.dbParameterGroups().forEach(group -> inUseParameterGroups.add(group.dbParameterGroupName()));
        }
      } catch (Exception ex) {
        // Without the in-use list every group looks unused.
        LOGGER.warning("Error listing instances for parameter group cleanup, skipping it: " + ex.getMessage());
        return;
      }

      DescribeDbParameterGroupsResponse response = rdsClient.describeDBParameterGroups();
      for (DBParameterGroup paramGroup : response.dbParameterGroups()) {
        if (!paramGroup.dbParameterGroupName().startsWith("test-")) {
          continue;
        }
        if (inUseParameterGroups.contains(paramGroup.dbParameterGroupName())) {
          continue;
        }
        if (isRecentlyCreated(paramGroup.dbParameterGroupArn(), paramGroup.dbParameterGroupName())) {
          continue;
        }

        staleCount++;
        if (dryRun) {
          LOGGER.info("Sweep dry run: would delete db-parameter-group " + paramGroup.dbParameterGroupName());
          continue;
        }
        LOGGER.finest("Deleting DB parameter group " + paramGroup.dbParameterGroupName());
        try {
          rdsClient.deleteDBParameterGroup(builder -> builder
              .dbParameterGroupName(paramGroup.dbParameterGroupName())
              .build());
        } catch (Exception ex) {
          LOGGER.warning(ex.getMessage());
        }
      }
      LOGGER.info("Sweep summary: db-parameter-group stale=" + staleCount + " dryRun=" + dryRun);
    } catch (Exception ex) {
      LOGGER.warning(ex.getMessage());
    }
  }

  // A group whose age is unknown is kept: deleting a live group fails a test run, and a leftover
  // only costs quota.
  private boolean isRecentlyCreated(final @Nullable String resourceArn, final String resourceName) {
    if (resourceArn == null) {
      return true;
    }
    try {
      ListTagsForResourceResponse tagsResponse = rdsClient.listTagsForResource(
          ListTagsForResourceRequest.builder()
              .resourceName(resourceArn)
              .build());
      String createdValue = null;
      for (Tag tag : tagsResponse.tagList()) {
        if ("created".equals(tag.key())) {
          createdValue = tag.value();
          break;
        }
      }
      if (createdValue != null) {
        try {
          // US English reads PST and PDT as Los Angeles time, the zone getTag() writes.
          ZonedDateTime createdTime = ZonedDateTime.parse(
              createdValue, DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss zzz", Locale.US));
          return createdTime.toInstant()
              .plus(CLEANUP_AGE_HOURS, ChronoUnit.HOURS)
              .isAfter(Instant.now());
        } catch (Exception parseEx) {
          LOGGER.finest("Could not parse 'created' tag for " + resourceName + ": " + parseEx.getMessage());
        }
      }
    } catch (Exception tagEx) {
      LOGGER.finest("Could not read tags for " + resourceName + ": " + tagEx.getMessage());
    }
    return true;
  }

  private Tag getTag() {
    ZoneId zoneId = ZoneId.of("America/Los_Angeles");
    ZonedDateTime zdt = Instant.now().atZone(zoneId);
    String timeStr = zdt.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss zzz"));
    return Tag.builder()
        .key("env").value("test-runner")
        .key("created").value(timeStr)
        .build();
  }
}
