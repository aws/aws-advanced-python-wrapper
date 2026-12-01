# Integration Tests

This documentation walks through the requirements and steps required to run and debug the integration tests locally.

## Prerequisites

- Docker Desktop:
    - [Docker Desktop for Mac](https://docs.docker.com/desktop/install/mac-install/)
    - [Docker Desktop for Windows](https://docs.docker.com/desktop/install/windows-install/)
- [Environment variables](#Environment-Variables)
- Poetry is installed and `poetry install` has been executed
  - Mac/Linux:
    - `curl -sSL https://install.python-poetry.org | python3 -`
    - `poetry install`
  - Windows (Powershell):
    - `(Invoke-WebRequest -Uri https://install.python-poetry.org -UseBasicParsing).Content | py -`
    - `poetry install`

### Aurora Test Requirements

- An AWS account with:
    - RDS permissions.
    - EC2 permissions so integration tests can add the current IP address in the Aurora cluster's EC2 security group.
    - XRay and Cloudwatch permissions for the integration tests to report telemetries.
    - For more information, see: [Setting Up for Amazon RDS User Guide](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/CHAP_SettingUp.html).

## Recommendations for ease of use

Here’s a quick summary of recommendations. More details are covered in the rest of this doc.
Use a .bashrc file to define default settings for your environment variables.

This way you don’t have to specify all the environment variables on the command-line each time you run the tests.

If you are only interested in running tests directly related to your changes, set the `FILTER` environment variable from
the command-line.
This will set the `FILTER` for your session until you either unset it or open up a new git bash session.

For example, to run only the IAM tests:

```
 export FILTER="test_iam"
./gradlew test-pg-aurora
./gradlew test-pg-aurora  # FILTER is still set to "test_iam"
unset FILTER  # Done testing the IAM tests, unset FILTER
```

## Running Aurora Integration Tests

1. Set up your environment variables
    1. If you don’t have one already, create a `.bashrc` file at `~/` if you are on Mac or `C:\Users\<your_username>\`
       if you are on PC
    2. Add the environment variables specified in the [Environment Variables section](#environment-variables) to
       your `.bashrc` file to set their default values. The default values can be overridden on the command line
2. Install Poetry
   - Mac/Linux:
       - `curl -sSL https://install.python-poetry.org | python3 -`
   - Windows (Powershell):
       - `(Invoke-WebRequest -Uri https://install.python-poetry.org -UseBasicParsing).Content | py -`
3. Execute `poetry install` to install the `aws_advanced_python_wrapper` module and the required dependencies
4. Open a git bash terminal in VSCode or Pycharm by opening the terminal window, clicking the dropdown, and then
   selecting “git bash”. The terminal window can be opened using “View → Tool Windows → Terminal” in Pycharm or “View →
   Terminal” in VSCode.
5. Run `source ~/.bashrc` in the new terminal to load your environment variables.
6. In the git bash terminal, navigate to the project root directory and execute a gradle integration test task, e.g.:
   `./gradlew test-pg-aurora`. Other tasks are defined in `tests/integration/host/build.gradle.kts`.

## Running async integration tests

The wrapper ships async counterparts to every sync integration test file. Async tests exercise `AsyncAwsWrapperConnection` (raw) and `create_async_engine` with the wrapper's dialects (`postgresql+aws_wrapper_psycopg` — shared with sync via `get_async_dialect_cls`; `mysql+aws_wrapper_aiomysql`). They are invoked via dedicated Gradle tasks, independent of the sync tasks:

| Deployment | Engine | Sync task | Async task |
|---|---|---|---|
| Aurora | PostgreSQL | `:integration-testing:test-pg-aurora` | `:integration-testing:test-pg-aurora-async` |
| Aurora | MySQL | `:integration-testing:test-mysql-aurora` | `:integration-testing:test-mysql-aurora-async` |
| RDS Multi-AZ | PostgreSQL | `:integration-testing:test-pg-multi-az` | `:integration-testing:test-pg-multi-az-async` |
| RDS Multi-AZ | MySQL | `:integration-testing:test-mysql-multi-az` | `:integration-testing:test-mysql-multi-az-async` |

Gradle tasks are invoked from the repository root via the wrapper (`./gradlew :integration-testing:<task-name>`). Environment variables are identical to the sync tasks (see the env-var table above). Sync and async tasks are disjoint — a single Gradle invocation runs only one axis. To cover both, run both tasks sequentially.

Async tests do not introduce any new pytest dependencies — they follow the repo's existing convention of `asyncio.run(inner())` inside sync `def test_...` functions (matching `tests/unit/test_aio_*.py`).

**Aurora Serverless v2 operational notes:**

1. **The harness manages only the region's `default` security group, also when `REUSE_RDS_DB=true`.**
   In reuse mode it still adds a rule for the runner's IP address there (TCP 3306 and 5432), and it leaves the rule in place when the run ends.
   If the reused cluster uses another security group, add the runner's outbound IP address to that group before you run any Gradle task, or connections to the cluster fail.
2. **Cold-start latency.** Serverless v2 can take 30–60 seconds to scale from 0 ACUs on the first connection. Warm the cluster with a trivial query (`SELECT 1`) before running timing-sensitive tests so that warmup cost isn't charged against a test's 600-second timeout.
3. **Topology-gated tests skip environmentally.** Multi-instance tests (failover, some read/write splitting assertions) need ≥2 instances to execute; they skip on single-writer topologies. Blue/Green and Global Database tests require specific engine versions / cluster configurations. Tests skipped under these conditions are environmental, not regressions — they are equivalent to the sync suite's existing behavior under the same cluster topology.

## Debugging Aurora Integration Tests - Pycharm

> [!WARNING]\
> The integration tests can only be debugged in Pycharm if you are using Pycharm Professional. Pycharm
> Professional can be downloaded separately from Pycharm Community. You will either need to get a license or sign up for
> a temporary trial. If you want to debug the integration tests but cannot get a license, you will need to use VSCode,
> which does not require a license.

1. Follow steps 1-5 from [Run Integration Tests](#running-aurora-integration-tests). Make sure you set the DEBUG_ENV
   environment variable to PYCHARM.
2. Create a remote debug configuration.
    1. Open your run/debug configurations by selecting Run -> Edit configurations... from the menu at the top.
    2. Click the + icon and select Python Debug Server.
    3. Give the configuration a name: Debug Python Integration Tests. Set the Port field to 5005. Under the Path
       mappings
       field, click on the folder icon. Click + and add the following mapping:

       Local path: `<path_to_project>/aws-advanced-python-wrapper`

       Remote path: `/app`

   4. Click OK, Apply, OK.
3. At the top right of the Pycharm window, click the dropdown arrow and select your newly created debug configuration
4. Click the bug symbol to start the debug configuration. Pycharm will begin listening for a debug connection
5. Navigate to your Pycharm git bash terminal. In the terminal, navigate to the project root directory. Execute a gradle
   integration test debug task, e.g.: `./gradlew debug-pg-aurora`. Other tasks are defined
   in `tests/integration/host/build.gradle.kts`
6. The logs in the console will print the following message prompting you to open the Pycharm debug window when the
   debugger has attached:
   `Attaching to the debugger - open the Pycharm debug tab and click resume to begin debugging your tests...`
   The debugger pauses at the entry point automatically. Set any desired breakpoints in the integration test code and
   then click resume to begin debugging.

## Debugging Aurora Integration Tests - VSCode

1. Follow steps 1-5 from [Run Integration Tests](#running-aurora-integration-tests). Make sure you set the DEBUG_ENV
   environment variable to VSCODE.
2. If you haven’t already, create a `launch.json` file in the `.vscode` directory. Add an `Attach` configuration as
   the [one provided in this repository](../../.vscode/launch.json).
3. Add any desired breakpoints to the integration test code.
4. Navigate to your Pycharm git bash terminal. In the terminal, navigate to the project root directory. Execute a Gradle
   integration test debug task, e.g.: `./gradlew debug-pg-aurora`. Other tasks are defined
   in `tests/integration/host/build.gradle.kts`.
5. Wait for the following message prompting you to attach the debugger from VSCode:
   `Starting debugpy - you may now attach to the debugger from vscode...`
6. In VSCode, open the Run/Debug window by clicking on the debug/start icon on the left side of the VSCode window. At
   the top, select the drop-down and then select the “Attach” configuration. Click the green start icon to attach the
   debugger.

## Environment Variables

| Environment Variable Name | Required | Description                                                                                                                                                                                                      | Example Value                                |
|---------------------------|----------|------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------|
| `DB_USERNAME`             | No       | The username to access the database. Defaults to `test_user`.                                                                                                                                                    | `admin`                                      |
| `DB_PASSWORD`             | No       | The database password. Defaults to `secret_password`.                                                                                                                                                            | `password`                                   |
| `DB_DATABASE_NAME`        | No       | Name of the database that will be used by the tests. The default database name is `test_database`.                                                                                                               | `test_db_name`                               |
| `RDS_DB_NAME`             | No       | The identifier of the existing Aurora cluster, Multi-AZ DB cluster or Multi-AZ DB instance to use, required when `REUSE_RDS_DB` is true. Without reuse, the harness gives the database it creates this identifier, or a random one that starts with `test-` when this is unset. | `db-identifier`                              |
| `RDS_DB_DOMAIN`           | No       | The existing database connection suffix. Use this variable to run against an existing database.                                                                                                                  | `XYZ.us-east-2.rds.amazonaws.com`            |
| `IAM_USER`                | No       | User within the database that is identified with AWSAuthenticationPlugin. This is used for AWS IAM Authentication and is optional                                                                                | `example_user_name`                          |
| `AWS_ACCESS_KEY_ID`       | Yes      | An AWS access key associated with an IAM user or role with RDS permissions.                                                                                                                                      | `ASIAIOSFODNN7EXAMPLE`                       |
| `AWS_SECRET_ACCESS_KEY`   | Yes      | The secret key associated with the provided AWS_ACCESS_KEY_ID.                                                                                                                                                   | `wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY`   |
| `AWS_SESSION_TOKEN`       | No       | The session token that comes with temporary AWS credentials, for example from an assumed role or MFA. See: [temporary AWS credentials](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_credentials_temp_use-resources.html). | `AQoDYXdzEJr...<remainder of session token>` |
| `REUSE_RDS_DB`            | No       | Set to true to run the tests against an existing database instead of creating one. Defaults to false.                                                                                                            | `false`                                      |
| `RDS_DB_REGION`           | No       | The database region. Defaults to `us-east-2`.                                                                                                                                                                    | `us-east-2`                                  |
| `MYSQL_VERSION`           | No       | The MySQL engine version of the Aurora and RDS test databases: `default` for the RDS default version, `latest` for the newest version, or a version number. Unset means `default`.                               | `latest`                                     |
| `PG_VERSION`              | No       | The PostgreSQL engine version of the Aurora and RDS test databases, with the same values as `MYSQL_VERSION`. Unset means `default`.                                                                              | `default`                                    |
| `NUM_INSTANCES`           | No       | Runs only the test environments with this number of database instances: `1`, `2`, `3` or `5`. When unset, the tests run on every supported size except 3-instance Aurora clusters.                               | `2`                                          |
| `FILTER`                  | No       | A pytest `-k` expression that selects the tests to run. See [Filtering tests](#filtering-tests).                                                                                                                 | `test_iam`                                   |
| `RDS_ENDPOINT`            | No       | A custom RDS API endpoint for the harness and the tests to use instead of the region's public one.                                                                                                               | `https://rds.us-east-2.amazonaws.com`        |
| `TEST_CONTAINER_REGISTRY` | No       | Where the harness pulls its container images from: `dockerhub` (the default) or `ecr`, which takes the same images from Amazon ECR Public and so avoids the Docker Hub pull limit. Toxiproxy always comes from the GitHub container registry. With `ecr`, the Gradle test tasks also turn off the Testcontainers Ryuk container and startup check (`TESTCONTAINERS_RYUK_DISABLED` and `TESTCONTAINERS_CHECKS_DISABLE`) unless you set those yourself, because both pull from Docker Hub. Any other value fails the run before it creates anything. | `ecr`                                        |
| `SKIP_IP_AUTHORIZATION`   | No       | Set to true when something else allows the runner's IP address in the region's `default` security group, as the CodeBuild workflows do. The harness then neither adds nor removes a rule for that address. Defaults to false. | `true`                                       |
| `SWEEP_DRY_RUN`           | No       | Controls the cleanup sweeps that run before each AWS test environment is built (see [Continuous integration](#continuous-integration)). Only `false`, in any letter case, deletes stale `test-` resources. Any other value, or none, only logs what the sweeps would delete. The sweeps also run when `REUSE_RDS_DB` is true, so with `false` they can delete a reused database or its instances when the identifiers start with `test-` and the resources are more than 12 hours old. | `false`                                      |
| `DEBUG_ENV`               | No       | The IDE you will be using to debug the tests, values are either `PYCHARM` or `VSCODE`                                                                                                                            | `PYCHARM`                                    |

## Managing Environment Variables

After following steps 1-3 from the [Run Integration Tests](#running-aurora-integration-tests) section, your default
integration test environment variables will be set. However, you can unset and/or override these variables from the git
bash terminal to quickly change the integration test settings. This is useful to quickly test different integration test
configurations. Some examples are shown below.

**Setting/Overriding an environment variable for the current git bash session**

`export FILTER="test_iam_using"`

**Setting/Overriding an environment variable for a single command**

`FILTER="test_iam_using or test_iam_valid" ./gradlew test-pg-aurora`

**Clearing an environment variable for the current git bash session**

`unset NUM_INSTANCES`

**Reloading defaults from .bashrc**

`source ~/.bashrc`

**Checking the value of an environment variable**

`echo $FILTER`

## Filtering tests

There are two ways to filter which tests you would like to run. The first way is likely faster/easier but the second way
can also be useful.

1. Via test name using the FILTER environment variable. This variable is passed to Pytest’s `-k` command-line flag to
   filter
   out tests. Pytest will run tests containing names matching the given string expression, which can include Python
   operators that use filenames, class names, and function names as variables. Make sure you wrap your string expression
   in
   quotes if it contains space(s). Some examples can be seen below. More info can be
   found [here](https://docs.pytest.org/en/7.1.x/how-to/usage.html#:~:text=run%20tests%20by%20keyword%20expressions).

    ```md
    # Runs tests whose name contains the substring "test_iam_using" or "test_iam_valid"
    
    export FILTER="test_iam_using or test_iam_valid"
    
    # Runs TestMyClass.test_something but not TestMyClass.test_method_simple
    
    export FILTER="MyClass and not method"
    ```

2. Via test group using the `exclude-<*>` system properties. There are two ways you can edit these.

   **Option 1**: Open up `TestEnvironmentProvider.java` and scroll down to the section that parses these properties. You
   can
   change the default passed to `System.getProperty()` to exclude or include these test groups. However, this will not
   work if the system property was already defined by the gradle task you are executing. For example, to disable the
   failover tests:

    ```java
    // Default was originally "false"
    final boolean excludeFailover = Boolean.parseBoolean(System.getProperty("exclude-failover", "true"));
    ```

   **Option 2**: Open up tests/integration/host/build.gradle.kts and edit the system property of the task you are
   executing.
   For example, to disable the failover tests:

    ```
    tasks.register<Test>("test-pg-aurora") {
        group = "verification"
        filter.includeTestsMatching("integration.host.TestRunner.runTests")
        doFirst {
            systemProperty("exclude-docker", "true")
            systemProperty("exclude-performance", "true")
            systemProperty("exclude-mysql-driver", "true")
            systemProperty("exclude-mysql-engine", "true")
            
            // Add this line to disable the failover tests
            systemProperty("exclude-failover", "true")
        }
    }
    ```

## Viewing test results

The test results can be viewed in the test report generated at
`tests/integration/container/reports/integration_tests.html`. The logs can be viewed from the console where you executed
the tests or by clicking `show details` on a given test in the test report.

## Continuous integration

The CodeBuild workflows, `integration_tests_codebuild.yml` and `blue_green_integration_tests_codebuild.yml`, run the integration tests on CodeBuild-hosted GitHub Actions runners.
Their jobs use the runner label `codebuild-pythonWrapper-${{ github.run_id }}-${{ github.run_attempt }}` and pull the test images from Amazon ECR Public (`TEST_CONTAINER_REGISTRY=ecr`).

CodeBuild runners can share a public IP address, so the workflow manages the security group rules instead of the harness:

- Each test job adds TCP 3306 and 5432 rules for its runner's address to the region's `default` security group, and records the address as a `runner-ip-*` artifact.
- One revoke job runs after all test jobs, even when they fail, and removes the rules for every recorded address.
- The workflows set `SKIP_IP_AUTHORIZATION=true`, so the harness neither adds nor removes rules itself.

The rule description is `Test run at <time>`, so the sweeps described below remove a rule that a cancelled run leaves behind once it is 12 hours old.
The workflows on GitHub-hosted runners leave `SKIP_IP_AUTHORIZATION` unset, and there the harness adds the rule when it builds the first AWS environment and removes it when the last one closes.
Other hosts can use the same public address as a runner, so every test job, on CodeBuild and on GitHub-hosted runners, sets `DB_PASSWORD` to a random value before it starts Gradle.
Only that job knows the password of the databases it creates, and GitHub masks the value in the job log.
The authorize step needs `ec2:AuthorizeSecurityGroupIngress`, and `ec2:UpdateSecurityGroupRuleDescriptionsIngress` to refresh the time of a rule that already exists.
The revoke job needs `ec2:RevokeSecurityGroupIngress`.

Before the harness builds an AWS test environment, it sweeps the region for resources that earlier runs left behind and that are more than 12 hours old:

- Aurora and RDS clusters and instances whose identifiers start with `test-` (for an Aurora cluster that still has instances, only its `test-` instances)
- Blue/Green deployments whose names start with `bgd-test-`
- cluster and DB parameter groups whose names start with `test-`, that no cluster or instance uses, and whose `created` tag is more than 12 hours old
- inbound rules of the `default` security group whose description is `Test run at <time>`

The sweeps touch nothing else, and they run only when the harness has AWS credentials.
Unless `SWEEP_DRY_RUN` is `false`, in any letter case, they delete nothing and log a `Sweep dry run:` line for each resource they would delete.
The workflows set `SWEEP_DRY_RUN=false` only on `main`, so a run on another branch only logs.
Each sweep ends with a `Sweep summary:` line that gives its count.
The sweeps use `rds:DescribeDBClusters`, `rds:DescribeDBInstances`, `rds:DescribeBlueGreenDeployments`, `rds:DescribeDBClusterParameterGroups`, `rds:DescribeDBParameterGroups`, `rds:ListTagsForResource`, `rds:DeleteDBCluster`, `rds:DeleteDBInstance`, `rds:DeleteBlueGreenDeployment`, `rds:DeleteDBClusterParameterGroup`, `rds:DeleteDBParameterGroup`, `ec2:DescribeSecurityGroups`, `ec2:DescribeSecurityGroupRules` and `ec2:RevokeSecurityGroupIngress`.
A sweep that lacks a permission logs a warning, and the run goes on.
