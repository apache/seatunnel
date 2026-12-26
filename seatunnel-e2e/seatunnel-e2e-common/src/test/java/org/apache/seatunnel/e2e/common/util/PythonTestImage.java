/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.e2e.common.util;

import org.testcontainers.DockerClientFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.images.RemoteDockerImage;
import org.testcontainers.images.builder.ImageFromDockerfile;
import org.testcontainers.utility.DockerImageName;

import com.github.dockerjava.api.command.InspectImageResponse;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/** Prepares Python in test images before runtime containers need package mirror access. */
public final class PythonTestImage {

    /**
     * Successful image names are reused by source-image string within this test JVM only. Failed
     * builds are not cached, and a cached mutable source tag is not pulled again in this JVM.
     * Testcontainers owns temporary-image cleanup; this map does not persist across test forks.
     */
    private static final Map<String, String> IMAGES = new ConcurrentHashMap<>();

    private PythonTestImage() {}

    /**
     * Returns the original engine image with Python available before any runtime JVM starts.
     * Package mirrors are needed only while building an image that does not already have Python.
     */
    public static String withPython(String sourceImage) {
        return IMAGES.computeIfAbsent(sourceImage, PythonTestImage::build);
    }

    /**
     * Pulls the trusted engine image and uses its inspected OS/architecture when available,
     * retaining its configured user. Pull or build failures propagate to test setup. Package
     * mirrors are needed at build time when Python is absent; this does not promise offline image
     * preparation.
     */
    private static String build(String sourceImage) {
        String pulledImage = new RemoteDockerImage(DockerImageName.parse(sourceImage)).get();
        InspectImageResponse image =
                DockerClientFactory.lazyClient().inspectImageCmd(pulledImage).exec();
        String recipe =
                recipe(
                        pulledImage,
                        image,
                        () -> new GenericContainer<>(DockerImageName.parse(pulledImage)));
        return new ImageFromDockerfile().withFileFromString("Dockerfile", recipe).get();
    }

    static String recipe(
            String pulledImage,
            InspectImageResponse image,
            Supplier<GenericContainer<?>> probeFactory) {
        if (image.getOs() != null
                && !image.getOs().isEmpty()
                && image.getArch() != null
                && !image.getArch().isEmpty()) {
            return dockerfile(
                    pulledImage,
                    image.getOs() + "/" + image.getArch(),
                    image.getConfig().getUser());
        }
        // A local image index may lack metadata or select a variant unlike the build host.
        try (GenericContainer<?> probe = probeFactory.get()) {
            probe.withNetworkMode("none");
            probe.withCreateContainerCmdModifier(cmd -> cmd.withEntrypoint("uname").withCmd("-m"));
            probe.withStartupCheckStrategy(new OneShotStartupCheckStrategy());
            probe.start();
            return dockerfile(
                    pulledImage,
                    linuxPlatform(probe.getLogs().trim()),
                    probe.getContainerInfo().getConfig().getUser());
        }
    }

    static String linuxPlatform(String machine) {
        switch (machine) {
            case "x86_64":
                return "linux/amd64";
            case "aarch64":
                return "linux/arm64";
            case "armv7l":
                return "linux/arm/v7";
            default:
                return "linux/" + machine;
        }
    }

    /**
     * Accepts only trusted engine-image names and Docker-inspected platform/user metadata, not job
     * input. Temporarily selects root for installation and restores any configured user; inherited
     * entrypoint, command, environment and working directory remain untouched. The build fails if
     * neither an existing interpreter nor a supported package manager can provide working Python.
     */
    static String dockerfile(String sourceImage, String platform, String user) {
        return "FROM --platform="
                + platform
                + " "
                + sourceImage
                + "\n"
                + (user == null || user.isEmpty() ? "" : "USER root\n")
                + "RUN set -eu; "
                + "if command -v python3 >/dev/null 2>&1; then :; "
                + "elif command -v apt-get >/dev/null 2>&1; then "
                + "apt-get update && DEBIAN_FRONTEND=noninteractive "
                + "apt-get install -y --no-install-recommends python3; "
                + "elif command -v dnf >/dev/null 2>&1; then dnf install -y python3; "
                + "elif command -v microdnf >/dev/null 2>&1; then microdnf install -y python3; "
                + "elif command -v yum >/dev/null 2>&1; then yum install -y python3; "
                + "elif command -v apk >/dev/null 2>&1; then apk add --no-cache python3; "
                + "else echo 'Unsupported package manager for installing python3' >&2; exit 1; fi; "
                + "python3 --version\n"
                + (user == null || user.isEmpty() ? "" : "USER " + user + "\n");
    }
}
