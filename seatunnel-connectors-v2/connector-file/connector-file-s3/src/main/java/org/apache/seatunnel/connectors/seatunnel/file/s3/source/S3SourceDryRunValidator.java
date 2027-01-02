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

package org.apache.seatunnel.connectors.seatunnel.file.s3.source;

import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.options.ConnectorCommonOptions;
import org.apache.seatunnel.api.options.table.ColumnOptions;
import org.apache.seatunnel.api.options.table.FieldOptions;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileBaseSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileDiscoveryMode;
import org.apache.seatunnel.connectors.seatunnel.file.config.FileFormat;
import org.apache.seatunnel.connectors.seatunnel.file.config.HadoopConf;
import org.apache.seatunnel.connectors.seatunnel.file.s3.config.S3FileSourceOptions;
import org.apache.seatunnel.connectors.seatunnel.file.s3.config.S3HadoopConf;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.s3a.AWSCredentialProviderList;
import org.apache.hadoop.fs.s3a.Constants;
import org.apache.hadoop.fs.s3a.DefaultS3ClientFactory;
import org.apache.hadoop.fs.s3a.S3AUtils;
import org.apache.hadoop.fs.s3a.S3ClientFactory.S3ClientCreationParameters;
import org.apache.hadoop.fs.s3a.auth.CredentialProviderListFactory;

import software.amazon.awssdk.awscore.AwsRequestOverrideConfiguration;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;

final class S3SourceDryRunValidator {
    private static final int NETWORK_TIMEOUT_MILLIS = 5000;

    private S3SourceDryRunValidator() {}

    /** Rejects schemas that require opening files or altering the configured field layout. */
    static void validateSchemaOptions(ReadonlyConfig options) {
        if (options.getOptional(ConnectorCommonOptions.TABLE_CONFIGS).isPresent()
                || !options.getOptional(ConnectorCommonOptions.SCHEMA).isPresent()) {
            throw new IllegalArgumentException(
                    "S3File connect dry-run requires a single table with an explicit inline schema.");
        }
        Map<String, Object> schema = options.get(ConnectorCommonOptions.SCHEMA);
        if (schema.containsKey(ColumnOptions.METADATA_TABLE_ID.key())
                || (!options.getOptional(FieldOptions.FIELDS).isPresent()
                        && !schema.containsKey(ColumnOptions.COLUMNS.key()))) {
            throw new IllegalArgumentException(
                    "S3File connect dry-run requires schema.fields or schema.columns, not metadata schema lookup.");
        }
        if (!Arrays.asList(FileFormat.TEXT, FileFormat.CSV, FileFormat.JSON, FileFormat.XML)
                .contains(options.get(FileBaseSourceOptions.FILE_FORMAT_TYPE))) {
            throw new IllegalArgumentException(
                    "S3File connect dry-run supports text, csv, json and xml without reading file contents.");
        }
        if (options.get(FileBaseSourceOptions.PARSE_PARTITION_FROM_PATH)
                || options.getOptional(FileBaseSourceOptions.READ_COLUMNS).isPresent()) {
            throw new IllegalArgumentException(
                    "S3File connect dry-run requires parse_partition_from_path=false and no read_columns to preserve the runtime schema.");
        }
    }

    /** Checks metadata with a private client, closing credentials even when client setup fails. */
    static void validate(ReadonlyConfig options) throws IOException {
        // The connection hook can be called directly, without the preceding schema hook.
        validateSchemaOptions(options);
        URI bucket = bucketUri(options);
        Path path = sourcePath(options, bucket);
        Configuration configuration = validationConfiguration(options, bucket);
        S3AUtils.intOption(
                configuration,
                Constants.MAXIMUM_CONNECTIONS,
                Constants.DEFAULT_MAXIMUM_CONNECTIONS,
                1);
        try (AWSCredentialProviderList credentials =
                        CredentialProviderListFactory.createAWSCredentialProviderList(
                                bucket, configuration);
                S3Client client = createClient(bucket, configuration, credentials)) {
            // S3A 3.4 enforces a 15-second minimum on socket and connection timeouts.
            // Bound each metadata call independently without changing S3A process-wide defaults.
            int timeout =
                    Math.min(
                            configuration.getInt(Constants.SOCKET_TIMEOUT, NETWORK_TIMEOUT_MILLIS),
                            configuration.getInt(
                                    Constants.ESTABLISH_TIMEOUT, NETWORK_TIMEOUT_MILLIS));
            validatePath(
                    client,
                    bucket.getHost(),
                    path,
                    options.get(FileBaseSourceOptions.DISCOVERY_MODE),
                    configuration.getInt(Constants.LIST_VERSION, Constants.DEFAULT_LIST_VERSION),
                    AwsRequestOverrideConfiguration.builder()
                            .apiCallTimeout(Duration.ofMillis(timeout))
                            .build());
        }
    }

    private static S3Client createClient(
            URI bucket, Configuration configuration, AWSCredentialProviderList credentials)
            throws IOException {
        DefaultS3ClientFactory factory = new DefaultS3ClientFactory();
        factory.setConf(configuration);
        try {
            return factory.createS3Client(
                    bucket,
                    new S3ClientCreationParameters()
                            .withCredentialSet(credentials)
                            .withPathUri(bucket)
                            .withEndpoint(
                                    configuration.getTrimmed(
                                            Constants.ENDPOINT, Constants.DEFAULT_ENDPOINT))
                            .withRegion(configuration.getTrimmed(Constants.AWS_REGION))
                            .withPathStyleAccess(
                                    configuration.getBoolean(Constants.PATH_STYLE_ACCESS, false))
                            .withRequesterPays(
                                    configuration.getBoolean(
                                            Constants.ALLOW_REQUESTER_PAYS,
                                            Constants.DEFAULT_ALLOW_REQUESTER_PAYS))
                            .withFipsEnabled(
                                    configuration.getBoolean(
                                            Constants.FIPS_ENDPOINT,
                                            Constants.ENDPOINT_FIPS_DEFAULT)));
        } catch (IllegalArgumentException e) {
            if (e.getCause() instanceof URISyntaxException) {
                // A URI syntax error can echo the complete endpoint, including user info.
                throw new IllegalArgumentException(
                        "S3File connect dry-run requires a valid fs.s3a.endpoint.");
            }
            throw e;
        }
    }

    /** Accepts only a bare S3A bucket URI, without echoing potentially sensitive input. */
    static URI bucketUri(ReadonlyConfig options) {
        URI bucket;
        try {
            bucket = URI.create(options.get(S3FileSourceOptions.S3_BUCKET));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "S3File connect dry-run requires an s3a://bucket URI.");
        }
        if (!"s3a".equals(bucket.getScheme())
                || bucket.getHost() == null
                || bucket.getUserInfo() != null
                || bucket.getPort() != -1
                || bucket.getQuery() != null
                || bucket.getFragment() != null
                || (!bucket.getPath().isEmpty() && !"/".equals(bucket.getPath()))) {
            throw new IllegalArgumentException(
                    "S3File connect dry-run requires an s3a://bucket URI.");
        }
        return bucket;
    }

    /** Keeps metadata requests inside the configured bucket, using the source's absolute path. */
    static Path sourcePath(ReadonlyConfig options, URI bucket) {
        Path path;
        try {
            path = new Path(options.get(FileBaseSourceOptions.FILE_PATH));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "S3File connect dry-run requires an absolute path in the configured bucket.");
        }
        URI uri = path.toUri();
        if (!path.isAbsolute()
                || (uri.getScheme() != null && !"s3a".equals(uri.getScheme()))
                || (uri.getAuthority() != null
                        && !bucket.getAuthority().equals(uri.getAuthority()))) {
            throw new IllegalArgumentException(
                    "S3File connect dry-run requires an absolute path in the configured bucket.");
        }
        return path;
    }

    /**
     * Preserves S3A connection settings but rejects filesystem side effects, custom client
     * lifecycle behavior, and encryption/credential-store paths not supported by this metadata-only
     * client. Disables retries so a preflight check does not inherit the production retry budget.
     */
    static Configuration validationConfiguration(ReadonlyConfig options, URI bucket) {
        HadoopConf hadoopConf = S3HadoopConf.buildWithReadOnlyConfig(options);
        Configuration configuration = hadoopConf.toConfiguration();
        hadoopConf.setExtraOptionsForConfiguration(configuration);
        configuration = S3AUtils.propagateBucketOptions(configuration, bucket.getHost());
        if (configuration.getBoolean(Constants.PURGE_EXISTING_MULTIPART, false)
                || !Constants.S3GUARD_METASTORE_NULL.equals(
                        configuration.get(
                                Constants.S3_METADATA_STORE_IMPL, Constants.S3GUARD_METASTORE_NULL))
                || !Constants.DEFAULT_S3_CLIENT_FACTORY_IMPL
                        .getName()
                        .equals(
                                configuration.get(
                                        Constants.S3_CLIENT_FACTORY_IMPL,
                                        Constants.DEFAULT_S3_CLIENT_FACTORY_IMPL.getName()))) {
            throw new IllegalArgumentException(
                    "S3File connect dry-run does not support multipart purge, S3Guard or a custom S3 client factory.");
        }
        if (!configuration.getTrimmed(Constants.S3A_SECURITY_CREDENTIAL_PROVIDER_PATH, "").isEmpty()
                || "SSE-C"
                        .equalsIgnoreCase(
                                configuration.getTrimmed(
                                        Constants.S3_ENCRYPTION_ALGORITHM,
                                        configuration.getTrimmed(
                                                Constants.SERVER_SIDE_ENCRYPTION_ALGORITHM, "")))) {
            throw new IllegalArgumentException(
                    "S3File connect dry-run does not support SSE-C or fs.s3a.security.credential.provider.path.");
        }
        clampTimeout(configuration, bucket, Constants.ESTABLISH_TIMEOUT);
        clampTimeout(configuration, bucket, Constants.SOCKET_TIMEOUT);
        for (String key :
                Arrays.asList(
                        Constants.MAX_ERROR_RETRIES,
                        Constants.RETRY_LIMIT,
                        Constants.RETRY_THROTTLE_LIMIT)) {
            S3AUtils.clearBucketOption(configuration, bucket.getHost(), key);
            configuration.setInt(key, 0);
        }
        return configuration;
    }

    /** Caps each network wait at five seconds for preflight, retaining stricter user limits. */
    private static void clampTimeout(Configuration configuration, URI bucket, String key) {
        long configured =
                configuration.getTimeDuration(key, NETWORK_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
        if (configured < 0) {
            throw new IllegalArgumentException(
                    "S3File connect dry-run requires non-negative " + key);
        }
        S3AUtils.clearBucketOption(configuration, bucket.getHost(), key);
        configuration.setInt(
                key,
                configured == 0
                        ? NETWORK_TIMEOUT_MILLIS
                        : (int) Math.min(configured, NETWORK_TIMEOUT_MILLIS));
    }

    /**
     * Tries HEAD first so exact objects need no listing permission. Only a missing object falls
     * back to one bounded prefix listing; permission and other failures must not be treated as
     * absence.
     */
    static void validatePath(
            S3Client client,
            String bucket,
            Path path,
            FileDiscoveryMode discoveryMode,
            int listVersion,
            AwsRequestOverrideConfiguration overrides)
            throws IOException {
        String key = path.toUri().getPath().substring(1);
        if (!key.isEmpty()) {
            try {
                client.headObject(
                        HeadObjectRequest.builder()
                                .bucket(bucket)
                                .key(key)
                                .overrideConfiguration(overrides)
                                .build());
                return;
            } catch (S3Exception e) {
                if (e.statusCode() != 404) {
                    throw e;
                }
            }
        }
        String prefix = key.isEmpty() || key.endsWith("/") ? key : key + "/";
        boolean empty;
        if (listVersion == 1) {
            ListObjectsResponse result =
                    client.listObjects(
                            ListObjectsRequest.builder()
                                    .overrideConfiguration(overrides)
                                    .bucket(bucket)
                                    .prefix(prefix)
                                    .delimiter("/")
                                    .maxKeys(1)
                                    .build());
            empty = result.contents().isEmpty() && result.commonPrefixes().isEmpty();
        } else {
            ListObjectsV2Response result =
                    client.listObjectsV2(
                            ListObjectsV2Request.builder()
                                    .overrideConfiguration(overrides)
                                    .bucket(bucket)
                                    .prefix(prefix)
                                    .delimiter("/")
                                    .maxKeys(1)
                                    .build());
            empty = result.contents().isEmpty() && result.commonPrefixes().isEmpty();
        }
        // Only a successful empty listing proves an accessible prefix awaiting its first file.
        if (empty && !key.isEmpty() && discoveryMode != FileDiscoveryMode.CONTINUOUS) {
            throw new FileNotFoundException(
                    "S3File connect dry-run could not find the configured batch source path.");
        }
    }
}
