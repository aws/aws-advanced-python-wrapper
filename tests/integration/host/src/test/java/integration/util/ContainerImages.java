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

import integration.TargetPythonVersion;
import java.util.Locale;
import java.util.logging.Logger;
import org.testcontainers.utility.DockerImageName;

/**
 * Docker Hub limits anonymous pulls per address, so a runner that shares its address can set
 * TEST_CONTAINER_REGISTRY=ecr to pull the same images from Amazon ECR Public instead.
 */
public final class ContainerImages {

  private static final Logger LOGGER = Logger.getLogger(ContainerImages.class.getName());

  private static final String DOCKER_HUB = "dockerhub";
  private static final String ECR = "ecr";
  private static final String ECR_DOCKER_LIBRARY = "public.ecr.aws/docker/library/";

  private static final boolean USE_ECR = resolveUseEcr();

  private ContainerImages() {
  }

  public static String pythonBase(TargetPythonVersion pythonVersion) {
    switch (pythonVersion) {
      case PYTHON_3_10:
        return dockerOfficialImage("python", "3.10");
      case PYTHON_3_11:
        return dockerOfficialImage("python", "3.11.5");
      case PYTHON_3_12:
        return dockerOfficialImage("python", "3.12");
      case PYTHON_3_13:
        return dockerOfficialImage("python", "3.13");
      case PYTHON_3_14:
        return dockerOfficialImage("python", "3.14");
      default:
        throw new UnsupportedOperationException(pythonVersion.toString());
    }
  }

  public static DockerImageName mysql() {
    return dockerOfficial("mysql", "lts");
  }

  public static DockerImageName postgres() {
    return dockerOfficial("postgres", "latest");
  }

  public static String xrayDaemon() {
    return pick("amazon/aws-xray-daemon", "public.ecr.aws/xray/aws-xray-daemon");
  }

  public static DockerImageName otelCollector() {
    return DockerImageName.parse(
        pick("amazon/aws-otel-collector", "public.ecr.aws/aws-observability/aws-otel-collector"));
  }

  public static DockerImageName toxiproxy() {
    return DockerImageName.parse("ghcr.io/shopify/toxiproxy:2.12.0");
  }

  // LocalStack 3.8.1 community (tag 3), which needs no auth token. Pinned by digest alone: Testcontainers
  // rejects a reference that has both a tag and a digest.
  public static DockerImageName localStack() {
    return DockerImageName.parse("public.ecr.aws/localstack/localstack@sha256:"
        + "b279c01f4cfb8f985a482e4014cabc1e2697b9d7a6c8c8db2e40f4d9f93687c7");
  }

  // The Testcontainers database classes check the image name against the Docker Hub one.
  private static DockerImageName dockerOfficial(String repository, String tag) {
    return DockerImageName.parse(dockerOfficialImage(repository, tag))
        .asCompatibleSubstituteFor(repository);
  }

  private static String dockerOfficialImage(String repository, String tag) {
    return (USE_ECR ? ECR_DOCKER_LIBRARY : "") + repository + ":" + tag;
  }

  private static String pick(String dockerHubImage, String ecrImage) {
    return USE_ECR ? ecrImage : dockerHubImage;
  }

  private static boolean resolveUseEcr() {
    String registry = System.getenv("TEST_CONTAINER_REGISTRY");
    if (StringUtils.isNullOrEmpty(registry)) {
      registry = DOCKER_HUB;
    }
    final String resolved = registry.trim().toLowerCase(Locale.ROOT);

    if (!ECR.equals(resolved) && !DOCKER_HUB.equals(resolved)) {
      throw new IllegalArgumentException(String.format(
          "Unsupported container registry '%s'. Expected '%s' or '%s'.", resolved, DOCKER_HUB, ECR));
    }

    LOGGER.finest(() -> "Pulling integration test container images from: " + resolved);
    return ECR.equals(resolved);
  }
}
