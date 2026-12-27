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

package org.apache.seatunnel.format.protobuf;

import org.apache.seatunnel.common.utils.FileUtils;
import org.apache.seatunnel.format.protobuf.exception.ProtobufFormatErrorCode;
import org.apache.seatunnel.format.protobuf.exception.SeaTunnelProtobufFormatException;

import com.github.os72.protocjar.Protoc;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.Descriptors;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

public class CompileDescriptor {

    // The bundled protoc has no macOS ARM64 binary. Keep other platforms on their existing
    // compiler so working offline installations do not require a new download.
    private static final String MACOS_ARM64_PROTOC_VERSION = "3.25.3";
    private static final String PROTO_FILE_NAME = ".proto";
    private static final String DESC_FILE_NAME = ".desc";

    public static Descriptors.Descriptor compileDescriptorTempFile(
            String protoContent, String messageName)
            throws IOException, InterruptedException, Descriptors.DescriptorValidationException {
        return compileDescriptorTempFile(protoContent, messageName, null);
    }

    static Descriptors.Descriptor compileDescriptorTempFile(
            String protoContent, String messageName, Path tempParentDir)
            throws IOException, InterruptedException, Descriptors.DescriptorValidationException {
        // Because Protobuf can only be dynamically parsed through the descriptor file, the file
        // needs to be compiled and generated. The following method is used here to solve the
        // problem: generate a temporary directory and compile .proto into a descriptor temporary
        // file. The temporary directory and files are deleted after each compilation.
        File tmpDir = createTempDirectory(tempParentDir);
        try {
            File protoFile = createProtoFile(tmpDir, protoContent);
            String targetDescPath = compileProtoToDescriptor(tmpDir, protoFile);

            try (FileInputStream fis = new FileInputStream(targetDescPath)) {
                DescriptorProtos.FileDescriptorSet descriptorSet =
                        DescriptorProtos.FileDescriptorSet.parseFrom(fis);
                Descriptors.FileDescriptor[] descriptorsArray = buildFileDescriptors(descriptorSet);
                return descriptorsArray[0].findMessageTypeByName(messageName);
            }
        } finally {
            // Delete the child files before the directory so the directory removal can succeed.
            // Best-effort cleanup must not mask the compilation result or failure.
            deleteQuietly(new File(tmpDir, PROTO_FILE_NAME));
            deleteQuietly(new File(tmpDir, DESC_FILE_NAME));
            deleteQuietly(tmpDir);
        }
    }

    private static void deleteQuietly(File file) {
        try {
            Files.deleteIfExists(file.toPath());
        } catch (IOException ignored) {
            // Cleanup is best effort; the original result or exception takes precedence.
        }
    }

    private static File createTempDirectory(Path tempParentDir) throws IOException {
        Path tmpDir =
                tempParentDir == null
                        ? Files.createTempDirectory("tmp_protobuf_")
                        : Files.createTempDirectory(tempParentDir, "tmp_protobuf_");
        return tmpDir.toFile();
    }

    private static File createProtoFile(File tmpDir, String protoContent) throws IOException {
        File protoFile = new File(tmpDir, PROTO_FILE_NAME);
        FileUtils.writeStringToFile(protoFile.getPath(), protoContent);
        return protoFile;
    }

    private static String compileProtoToDescriptor(File tmpDir, File protoFile)
            throws IOException, InterruptedException {
        String targetDesc = tmpDir + "/" + DESC_FILE_NAME;

        int exitCode =
                Protoc.runProtoc(
                        buildProtocArgs(
                                protoFile,
                                targetDesc,
                                System.getProperty("os.name", ""),
                                System.getProperty("os.arch", "")));

        if (exitCode != 0) {
            throw new SeaTunnelProtobufFormatException(
                    ProtobufFormatErrorCode.DESCRIPTOR_CONVERT_FAILED,
                    "Protoc compile error, exit code: " + exitCode);
        }
        return targetDesc;
    }

    /**
     * Builds the complete protoc argument list for one schema compilation.
     *
     * <p>Kept pure and package-private so the platform gate is assertable on any CI host. The
     * compiler version selector is prepended only on macOS ARM64; every other platform keeps the
     * earlier arguments in the earlier order.
     *
     * @param protoFile schema file to compile
     * @param targetDesc descriptor file protoc writes
     * @param osName value of the {@code os.name} system property
     * @param osArch value of the {@code os.arch} system property
     * @return protoc arguments, with the version selector first when one is selected
     */
    static String[] buildProtocArgs(
            File protoFile, String targetDesc, String osName, String osArch) {
        List<String> protocArgs = new ArrayList<>();
        if (isMacOsArm64(osName, osArch)) {
            // protoc-jar consumes "-v<version>" itself and resolves that exact compiler release
            // instead of its bundled one, which has no macOS ARM64 binary.
            protocArgs.add("-v" + MACOS_ARM64_PROTOC_VERSION);
        }
        protocArgs.add("--proto_path=" + protoFile.getParent());
        protocArgs.add("--descriptor_set_out=" + targetDesc);
        protocArgs.add(protoFile.getPath());
        return protocArgs.toArray(new String[0]);
    }

    /**
     * Detects macOS ARM64 for compiler selection.
     *
     * <p>Accepting {@code arm64} is a defensive superset only: protoc-jar 3.11.4 normalizes {@code
     * aarch64} to its native classifier and has no such mapping for {@code arm64}.
     */
    private static boolean isMacOsArm64(String osName, String osArch) {
        String name = osName.toLowerCase(Locale.ROOT);
        boolean macOs = name.startsWith("mac os x") || name.startsWith("macosx");
        if (!macOs) {
            return false;
        }
        String arch = osArch.toLowerCase(Locale.ROOT);
        return "arm64".equals(arch) || "aarch64".equals(arch);
    }

    private static Descriptors.FileDescriptor[] buildFileDescriptors(
            DescriptorProtos.FileDescriptorSet descriptorSet)
            throws Descriptors.DescriptorValidationException {
        List<DescriptorProtos.FileDescriptorProto> fileDescriptors = descriptorSet.getFileList();
        Descriptors.FileDescriptor[] descriptorsArray =
                new Descriptors.FileDescriptor[fileDescriptors.size()];
        for (int i = 0; i < fileDescriptors.size(); i++) {
            descriptorsArray[i] =
                    Descriptors.FileDescriptor.buildFrom(
                            fileDescriptors.get(i), new Descriptors.FileDescriptor[] {});
        }
        return descriptorsArray;
    }
}
