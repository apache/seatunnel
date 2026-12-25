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

package org.apache.seatunnel.core.starter.utils;

import org.apache.seatunnel.shade.com.typesafe.config.Config;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigFactory;
import org.apache.seatunnel.shade.com.typesafe.config.ConfigUtil;

import org.apache.seatunnel.api.configuration.ConfigAdapter;
import org.apache.seatunnel.core.starter.exception.ConfigCheckException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class ConfigBuilderTest {

    @Test
    public void testInvalidPathKeysSurviveConfigShadeRoundTrip() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("^t_nova_.*$", "string");
        fields.put("a:b", "long");
        fields.put("a\"b\\c", "string");
        fields.put("${FOO}", "boolean");
        fields.put("", "int");
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("fields", fields);
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("schema", schema);
        Map<String, Object> configMap = new LinkedHashMap<>();
        configMap.put("source", Arrays.asList(source));
        configMap.put("sink", Arrays.asList(new LinkedHashMap<>()));

        Config config = ConfigShadeUtils.decryptConfig(ConfigBuilder.of(configMap));
        Map<?, ?> actualFields =
                config.getConfigList("source")
                        .get(0)
                        .getConfig("schema")
                        .getConfig("fields")
                        .root()
                        .unwrapped();
        Assertions.assertEquals(fields, actualFields);
    }

    @Test
    public void testWhitespacePaddedKeysTrimmedUnlessGuardQuotesWholeKey() {
        Map<String, Object> fields = new LinkedHashMap<>();
        // Parsable keys keep path semantics: surrounding unquoted whitespace is trimmed.
        fields.put("  padded  ", "trimmed");
        fields.put("  job.mode  ", "dotted");
        // Unparsable keys: the guard quotes each whole key, so padding stays literal.
        fields.put("  ^t_nova_.*$  ", "regex");
        fields.put("  ${FOO}  ", "literal");
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("fields", fields);
        Map<String, Object> source = new LinkedHashMap<>();
        source.put("schema", schema);
        Map<String, Object> configMap = new LinkedHashMap<>();
        configMap.put("source", Arrays.asList(source));
        configMap.put("sink", Arrays.asList(new LinkedHashMap<>()));

        assertWhitespacePaddedKeys(ConfigBuilder.of(configMap));
        assertWhitespacePaddedKeys(ConfigShadeUtils.decryptConfig(ConfigBuilder.of(configMap)));
    }

    @Test
    public void testQuotedLiteralKeysSurviveConfigFileLoad(@TempDir Path tempDir)
            throws IOException {
        Config config = ConfigBuilder.of(writeLiteralKeyConfigFile(tempDir, false));

        Assertions.assertEquals("BATCH", config.getConfig("env").getString("job.mode"));
        assertLiteralSchemaFields(config);
    }

    @Test
    public void testQuotedLiteralKeysSurviveConfigFileLoadWithUserVariables(@TempDir Path tempDir)
            throws IOException {
        Config config =
                ConfigBuilder.of(
                        writeLiteralKeyConfigFile(tempDir, true),
                        Arrays.asList("jobName=quoted_key_job"));

        Assertions.assertEquals("quoted_key_job", config.getConfig("env").getString("job.name"));
        assertLiteralSchemaFields(config);
    }

    /** The distinct fallback value exposes an unintended fallback after a valid adapter result. */
    @Test
    public void testConfigAdapterPathKeepsLiteralKeysAndValues(@TempDir Path tempDir)
            throws IOException {
        Path configFile = tempDir.resolve("fallback.conf");
        Files.write(
                configFile,
                "origin = \"fallback\"\nsource { FakeSource {} }\nsink { Console {} }\n"
                        .getBytes(StandardCharsets.UTF_8));

        Map<String, Object> adapterConfig = new LinkedHashMap<>();
        adapterConfig.put("origin", "adapter");
        adapterConfig.put(
                "source",
                Arrays.asList(
                        Collections.singletonMap(
                                "schema",
                                Collections.singletonMap("fields", literalSchemaFields()))));
        adapterConfig.put(
                "sink", Arrays.asList(Collections.singletonMap("plugin_name", "Console")));

        ConfigAdapter adapter = mock(ConfigAdapter.class);
        when(adapter.loadConfig(configFile)).thenReturn(adapterConfig);

        Config config = ConfigBuilder.of(adapter, configFile, Collections.<String>emptyList());

        Assertions.assertEquals("adapter", config.getString("origin"));
        assertLiteralSchemaFields(config);
    }

    /** Quoted values remain literal for ConfigBuilder's variable substitution. */
    @Test
    public void testQuotedPlaceholderIsSubstitutedFromUserVariables(@TempDir Path tempDir)
            throws IOException {
        String configText =
                "env { job.name = \"prefix-${jobName$}\" }\nsource { FakeSource {} }\nsink { Console {} }\n";

        // HOCON leaves quoted placeholders for ConfigBuilder to resolve.
        Assertions.assertEquals(
                "prefix-${jobName$}",
                ConfigFactory.parseString(configText).getConfig("env").getString("job.name"));

        Path configFile = tempDir.resolve("variables.conf");
        Files.write(configFile, configText.getBytes(StandardCharsets.UTF_8));

        Config config = ConfigBuilder.of(configFile, Arrays.asList("jobName$=quoted_key_job"));

        Assertions.assertEquals(
                "prefix-quoted_key_job", config.getConfig("env").getString("job.name"));
    }

    @Test
    public void testConfigDesensitizationSort() {
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("a", "1");
        config.put("b", "1");
        config.put("c", "1");
        config.put("d", "1");
        config.put("e", "1");
        config.put("f", "1");

        Map<String, Object> desensitizationConfig =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getSensitiveOptions(null));
        List<String> keys = new ArrayList<>(desensitizationConfig.keySet());
        Assertions.assertIterableEquals(Arrays.asList("a", "b", "c", "d", "e", "f"), keys);
    }

    @Test
    public void testConfigDesensitizationMasksJdbcUrls() {
        Map<String, Object> source = new LinkedHashMap<>();
        source.put(
                "url",
                "jdbc:mysql://alice:secret-password@db.example.com:3306/orders?token=secret-token");
        source.put("metadata_url", "https://catalog.example.com/tables");

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("source", Arrays.asList(source));

        Map<String, Object> desensitized =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getLogDesensitizationOptions(null));
        List<?> sources = (List<?>) desensitized.get("source");
        Map<?, ?> desensitizedSource = (Map<?, ?>) sources.get(0);

        Assertions.assertEquals("******", desensitizedSource.get("url"));
        Assertions.assertEquals(
                "https://catalog.example.com/tables", desensitizedSource.get("metadata_url"));
    }

    @Test
    public void testConfigDesensitizationMasksKafkaJaasConfig() {
        Map<String, Object> jaasConfig = new LinkedHashMap<>();
        jaasConfig.put(
                "config",
                "org.apache.kafka.common.security.scram.ScramLoginModule required "
                        + "username=\"alice\" password=\"secret\";");

        Map<String, Object> saslConfig = new LinkedHashMap<>();
        saslConfig.put("jaas", jaasConfig);

        Map<String, Object> kafkaConfig = new LinkedHashMap<>();
        kafkaConfig.put("bootstrap.servers", "localhost:9092");
        kafkaConfig.put("sasl", saslConfig);

        Map<String, Object> source = new LinkedHashMap<>();
        source.put("kafka.config", kafkaConfig);

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("source", Arrays.asList(source));

        Map<String, Object> desensitized =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getLogDesensitizationOptions(null));
        List<?> sources = (List<?>) desensitized.get("source");
        Map<?, ?> desensitizedSource = (Map<?, ?>) sources.get(0);
        Map<?, ?> desensitizedKafkaConfig = (Map<?, ?>) desensitizedSource.get("kafka.config");
        Map<?, ?> desensitizedSaslConfig = (Map<?, ?>) desensitizedKafkaConfig.get("sasl");
        Map<?, ?> desensitizedJaasConfig = (Map<?, ?>) desensitizedSaslConfig.get("jaas");

        Assertions.assertEquals("******", desensitizedJaasConfig.get("config"));
        Assertions.assertEquals("localhost:9092", desensitizedKafkaConfig.get("bootstrap.servers"));
    }

    @Test
    public void testConfigDesensitizationMasksConnectionStrings() {
        Map<String, Object> source = new LinkedHashMap<>();
        source.put(
                "connection_string",
                "Endpoint=sb://example/;SharedAccessKeyName=name;SharedAccessKey=secret;");
        source.put("event_hub_name", "events");

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("source", Arrays.asList(source));

        Map<String, Object> desensitized =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getLogDesensitizationOptions(null));
        List<?> sources = (List<?>) desensitized.get("source");
        Map<?, ?> desensitizedSource = (Map<?, ?>) sources.get(0);

        Assertions.assertEquals("******", desensitizedSource.get("connection_string"));
        Assertions.assertEquals("events", desensitizedSource.get("event_hub_name"));
        Assertions.assertFalse(
                ConfigShadeUtils.getSensitiveOptions(null).contains("connection_string"));
    }

    @Test
    public void testConfigDesensitizationMasksSnmpCommunity() {
        Map<String, Object> sink = new LinkedHashMap<>();
        sink.put("host", "127.0.0.1");
        sink.put("community", "private-community");

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("sink", Arrays.asList(sink));

        Map<String, Object> desensitized =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getLogDesensitizationOptions(null));
        List<?> sinks = (List<?>) desensitized.get("sink");
        Map<?, ?> desensitizedSink = (Map<?, ?>) sinks.get(0);

        Assertions.assertEquals("******", desensitizedSink.get("community"));
        Assertions.assertEquals("127.0.0.1", desensitizedSink.get("host"));
    }

    @Test
    public void testConfigDesensitizationMasksSalesforceSecretsWithoutAddingEncryptionKeys() {
        Map<String, Object> connector = new LinkedHashMap<>();
        connector.put("client_secret", "private-secret");
        connector.put("security_token", "private-token");
        connector.put("object_name", "Account");
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("source", Arrays.asList(connector));
        config.put("sink", Arrays.asList(connector));
        Map<String, Object> masked =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getLogDesensitizationOptions(null));
        for (String role : Arrays.asList("source", "sink")) {
            Map<?, ?> entry = (Map<?, ?>) ((List<?>) masked.get(role)).get(0);
            Assertions.assertEquals("******", entry.get("client_secret"));
            Assertions.assertEquals("******", entry.get("security_token"));
            Assertions.assertEquals("Account", entry.get("object_name"));
        }
        Assertions.assertFalse(
                ConfigShadeUtils.getSensitiveOptions(null).contains("client_secret"));
        Assertions.assertFalse(
                ConfigShadeUtils.getSensitiveOptions(null).contains("security_token"));
    }

    @Test
    public void testPaimonRestCredentialsAreMaskedWithoutChangingEncryptionKeys() {
        Map<String, Object> connector = new LinkedHashMap<>();
        connector.put("token", "test-bearer");
        connector.put("token.provider", "bear");
        connector.put("dlf.access-key-id", "test-id");
        connector.put("dlf.access-key-secret", "test-secret");
        connector.put("dlf.security-token", "test-session");
        Map<String, Object> dlf = new LinkedHashMap<>();
        dlf.put("access-key-id", "nested-id");
        dlf.put("access-key-secret", "nested-secret");
        dlf.put("security-token", "nested-session");
        dlf.put("region", "cn-hangzhou");
        connector.put("dlf", dlf);
        Map<String, Object> masked =
                ConfigBuilder.configDesensitization(
                        connector, ConfigShadeUtils.getLogDesensitizationOptions(null));
        for (String key :
                Arrays.asList(
                        "token",
                        "dlf.access-key-id",
                        "dlf.access-key-secret",
                        "dlf.security-token")) {
            Assertions.assertEquals("******", masked.get(key));
        }
        Assertions.assertEquals("bear", masked.get("token.provider"));
        Map<?, ?> maskedDlf = (Map<?, ?>) masked.get("dlf");
        for (String key : Arrays.asList("access-key-id", "access-key-secret", "security-token")) {
            Assertions.assertEquals("******", maskedDlf.get(key));
        }
        Assertions.assertEquals("cn-hangzhou", maskedDlf.get("region"));
        Assertions.assertEquals("test-secret", connector.get("dlf.access-key-secret"));
        Assertions.assertFalse(
                ConfigShadeUtils.getSensitiveOptions(null).contains("dlf.access-key-secret"));
    }

    @Test
    public void testConfigDesensitizationMasksWooCommerceCredentialsWithoutAddingEncryptionKeys() {
        Map<String, Object> connector = new LinkedHashMap<>();
        connector.put("consumer_key", "test-consumer-key");
        connector.put("consumer_secret", "test-consumer-secret");
        connector.put("url", "https://store.example.com");
        Map<String, Object> config = new LinkedHashMap<>();
        config.put("source", Arrays.asList(connector));

        Map<String, Object> masked =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getLogDesensitizationOptions(null));
        Map<?, ?> source = (Map<?, ?>) ((List<?>) masked.get("source")).get(0);
        Assertions.assertEquals("******", source.get("consumer_key"));
        Assertions.assertEquals("******", source.get("consumer_secret"));
        Assertions.assertEquals("https://store.example.com", source.get("url"));
        Assertions.assertEquals("test-consumer-key", connector.get("consumer_key"));
        Assertions.assertEquals("test-consumer-secret", connector.get("consumer_secret"));
        Assertions.assertFalse(ConfigShadeUtils.getSensitiveOptions(null).contains("consumer_key"));
        Assertions.assertFalse(
                ConfigShadeUtils.getSensitiveOptions(null).contains("consumer_secret"));
    }

    @Test
    public void testConfigDesensitizationMasksS3CredentialOptions() {
        Map<String, Object> accessKeyConfig = new LinkedHashMap<>();
        accessKeyConfig.put("key", "access-key");

        Map<String, Object> s3aConfig = new LinkedHashMap<>();
        s3aConfig.put("endpoint", "http://localhost:9000");
        s3aConfig.put("path.style.access", "true");
        s3aConfig.put("aws.credentials.provider", "SimpleAWSCredentialsProvider");
        s3aConfig.put("access", accessKeyConfig);

        Map<String, Object> fsConfig = new LinkedHashMap<>();
        fsConfig.put("s3a", s3aConfig);

        Map<String, Object> checkpointConfig = new LinkedHashMap<>();
        checkpointConfig.put("fs", fsConfig);
        checkpointConfig.put("fs.s3a.access-key", "access-key");
        checkpointConfig.put("fs.s3a.secret.key", "secret-key");

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("checkpoint", checkpointConfig);

        Map<String, Object> desensitized =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getSensitiveOptions(null));
        Map<?, ?> desensitizedCheckpoint = (Map<?, ?>) desensitized.get("checkpoint");
        Map<?, ?> desensitizedFsConfig = (Map<?, ?>) desensitizedCheckpoint.get("fs");
        Map<?, ?> desensitizedS3aConfig = (Map<?, ?>) desensitizedFsConfig.get("s3a");
        Map<?, ?> desensitizedAccessConfig = (Map<?, ?>) desensitizedS3aConfig.get("access");

        Assertions.assertEquals("******", desensitizedAccessConfig.get("key"));
        Assertions.assertEquals("******", desensitizedCheckpoint.get("fs.s3a.access-key"));
        Assertions.assertEquals("******", desensitizedCheckpoint.get("fs.s3a.secret.key"));
        Assertions.assertEquals("http://localhost:9000", desensitizedS3aConfig.get("endpoint"));
        Assertions.assertEquals("true", desensitizedS3aConfig.get("path.style.access"));
        Assertions.assertEquals(
                "SimpleAWSCredentialsProvider",
                desensitizedS3aConfig.get("aws.credentials.provider"));
    }

    @Test
    public void testConfigDesensitizationKeepsSchemaFieldsReadable() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("access_token", "string");
        fields.put("user-password", "string");

        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("fields", fields);

        Map<String, Object> source = new LinkedHashMap<>();
        source.put("schema", schema);

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("source", Arrays.asList(source));

        Map<String, Object> desensitized =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getLogDesensitizationOptions(null));
        List<?> sources = (List<?>) desensitized.get("source");
        Map<?, ?> desensitizedSource = (Map<?, ?>) sources.get(0);
        Map<?, ?> desensitizedSchema = (Map<?, ?>) desensitizedSource.get("schema");
        Map<?, ?> desensitizedFields = (Map<?, ?>) desensitizedSchema.get("fields");

        Assertions.assertEquals("string", desensitizedFields.get("access_token"));
        Assertions.assertEquals("string", desensitizedFields.get("user-password"));
    }

    @Test
    public void testConfigDesensitizationPreservesExactSensitiveColumnNamesInSchemaFields() {
        Map<String, Object> nestedRow = new LinkedHashMap<>();
        nestedRow.put("password", "string");
        nestedRow.put("secret_key", "bigint");

        Map<String, Object> sensitiveNamedRow = new LinkedHashMap<>();
        sensitiveNamedRow.put("token", "string");
        sensitiveNamedRow.put("user_id", "bigint");

        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("password", "string");
        fields.put("username", "string");
        fields.put("token", "string");
        fields.put("auth", sensitiveNamedRow);
        fields.put("access_key", "decimal(10, 2)");
        fields.put("secret_key", "map<string, string>");
        fields.put("client_secret", "array<int>");
        fields.put("user_access_key", "timestamp");
        fields.put("profile", nestedRow);

        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("fields", fields);

        Map<String, Object> tableFields = new LinkedHashMap<>();
        tableFields.put("password", "string");
        tableFields.put("token", "bigint");
        Map<String, Object> tableConfig = new LinkedHashMap<>();
        tableConfig.put("schema", Collections.singletonMap("fields", tableFields));

        Map<String, Object> source = new LinkedHashMap<>();
        source.put("password", "real-source-password");
        source.put("username", "real-source-user");
        source.put("schema", schema);
        source.put("tables_configs", Collections.singletonList(tableConfig));

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("source", Collections.singletonList(source));

        Map<String, Object> desensitized =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getLogDesensitizationOptions(null));
        Map<?, ?> desensitizedSource = (Map<?, ?>) ((List<?>) desensitized.get("source")).get(0);

        Assertions.assertEquals("******", desensitizedSource.get("password"));
        Assertions.assertEquals("******", desensitizedSource.get("username"));

        Map<?, ?> desensitizedFields =
                (Map<?, ?>) ((Map<?, ?>) desensitizedSource.get("schema")).get("fields");
        Assertions.assertEquals("string", desensitizedFields.get("password"));
        Assertions.assertEquals("string", desensitizedFields.get("username"));
        Assertions.assertEquals("string", desensitizedFields.get("token"));
        Assertions.assertEquals("decimal(10, 2)", desensitizedFields.get("access_key"));
        Assertions.assertEquals("map<string, string>", desensitizedFields.get("secret_key"));
        Assertions.assertEquals("array<int>", desensitizedFields.get("client_secret"));
        Assertions.assertEquals("timestamp", desensitizedFields.get("user_access_key"));

        Map<?, ?> desensitizedAuthRow = (Map<?, ?>) desensitizedFields.get("auth");
        Assertions.assertEquals("string", desensitizedAuthRow.get("token"));
        Assertions.assertEquals("bigint", desensitizedAuthRow.get("user_id"));

        Map<?, ?> desensitizedNestedRow = (Map<?, ?>) desensitizedFields.get("profile");
        Assertions.assertEquals("string", desensitizedNestedRow.get("password"));
        Assertions.assertEquals("bigint", desensitizedNestedRow.get("secret_key"));

        Map<?, ?> desensitizedTableConfig =
                (Map<?, ?>) ((List<?>) desensitizedSource.get("tables_configs")).get(0);
        Map<?, ?> desensitizedTableFields =
                (Map<?, ?>) ((Map<?, ?>) desensitizedTableConfig.get("schema")).get("fields");
        Assertions.assertEquals("string", desensitizedTableFields.get("password"));
        Assertions.assertEquals("bigint", desensitizedTableFields.get("token"));
    }

    @Test
    public void testConfigDesensitizationRedactsUnexpectedValuesInsideColumnMaps() {
        Map<String, Object> nestedRowWithSecret = new LinkedHashMap<>();
        nestedRowWithSecret.put("password", "string");
        nestedRowWithSecret.put("secret_key", "not-a-seatunnel-type");
        nestedRowWithSecret.put("jdbc_col", "jdbc:mysql://alice:secret@db.example.com:3306/app");

        Map<String, Object> unexpectedAuthMap = new LinkedHashMap<>();
        unexpectedAuthMap.put("token", "string");
        unexpectedAuthMap.put("raw_secret", "must-fail-closed");

        Map<String, Object> schemaFields = new LinkedHashMap<>();
        schemaFields.put("password", "string");
        schemaFields.put("secret_key", "real-secret-value");
        schemaFields.put("token", "decimal_secret_10, secret_2");
        schemaFields.put("client_secret", Arrays.asList("secret-1", "secret-2"));
        schemaFields.put("auth", unexpectedAuthMap);
        schemaFields.put("profile", nestedRowWithSecret);
        schemaFields.put(
                "unexpected_list",
                Collections.singletonList(Collections.singletonMap("password", "string")));

        Map<String, Object> source = new LinkedHashMap<>();
        source.put("schema", Collections.singletonMap("fields", schemaFields));

        Map<String, Object> fieldMapper = new LinkedHashMap<>();
        fieldMapper.put("password", "user_pwd");
        fieldMapper.put("auth", "jdbc:mysql://alice:secret@db.example.com:3306/app");
        fieldMapper.put("access_key", "Endpoint=sb://example/;SharedAccessKey=secret;");
        fieldMapper.put("token", Arrays.asList("secret-token"));
        fieldMapper.put("secret_key", Collections.singletonMap("inner", "leaked"));
        fieldMapper.put("nested", Collections.singletonMap("password", "nested-secret"));

        Map<String, Object> fieldMapperPlugin = new LinkedHashMap<>();
        fieldMapperPlugin.put("plugin_name", "FieldMapper");
        fieldMapperPlugin.put("field_mapper", fieldMapper);

        Map<String, Object> validVectorSpec = new LinkedHashMap<>();
        validVectorSpec.put("field", "token_src");
        validVectorSpec.put("modality", "image/jpeg");
        validVectorSpec.put("format", "url");

        Map<String, Object> vectorSpecWithUnexpectedSecret = new LinkedHashMap<>();
        vectorSpecWithUnexpectedSecret.put("field", "body_col");
        vectorSpecWithUnexpectedSecret.put("secret_key", "leaked-descendant");

        Map<String, Object> sensitiveVectorSpecWithExtraKey = new LinkedHashMap<>();
        sensitiveVectorSpecWithExtraKey.put("field", "col_a");
        sensitiveVectorSpecWithExtraKey.put("api_key", "leaked-api-key");

        Map<String, Object> vectorizationFields = new LinkedHashMap<>();
        vectorizationFields.put("password", "password_vec");
        vectorizationFields.put("token", validVectorSpec);
        vectorizationFields.put("auth", Arrays.asList("col_1", validVectorSpec));
        vectorizationFields.put("embedding_col", vectorSpecWithUnexpectedSecret);
        vectorizationFields.put("secret_key", sensitiveVectorSpecWithExtraKey);

        Map<String, Object> embeddingPlugin = new LinkedHashMap<>();
        embeddingPlugin.put("plugin_name", "Embedding");
        embeddingPlugin.put("vectorization_fields", vectorizationFields);

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("source", Collections.singletonList(source));
        config.put("transform", Arrays.asList(fieldMapperPlugin, embeddingPlugin));

        Map<String, Object> desensitized =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getLogDesensitizationOptions(null));

        Map<?, ?> desensitizedSource = (Map<?, ?>) ((List<?>) desensitized.get("source")).get(0);
        Map<?, ?> desensitizedSchemaFields =
                (Map<?, ?>) ((Map<?, ?>) desensitizedSource.get("schema")).get("fields");
        Assertions.assertEquals("string", desensitizedSchemaFields.get("password"));
        Assertions.assertEquals("******", desensitizedSchemaFields.get("secret_key"));
        Assertions.assertEquals("******", desensitizedSchemaFields.get("token"));
        Assertions.assertEquals(
                Arrays.asList("******", "******"), desensitizedSchemaFields.get("client_secret"));
        Assertions.assertEquals("******", desensitizedSchemaFields.get("auth"));

        Map<?, ?> desensitizedProfile = (Map<?, ?>) desensitizedSchemaFields.get("profile");
        Assertions.assertEquals("string", desensitizedProfile.get("password"));
        Assertions.assertEquals("******", desensitizedProfile.get("secret_key"));
        Assertions.assertEquals("******", desensitizedProfile.get("jdbc_col"));

        List<?> unexpectedList = (List<?>) desensitizedSchemaFields.get("unexpected_list");
        Assertions.assertEquals("******", ((Map<?, ?>) unexpectedList.get(0)).get("password"));

        List<?> transforms = (List<?>) desensitized.get("transform");
        Map<?, ?> desensitizedFieldMapper =
                (Map<?, ?>) findPluginByName(transforms, "FieldMapper").get("field_mapper");
        Assertions.assertEquals("user_pwd", desensitizedFieldMapper.get("password"));
        Assertions.assertEquals("******", desensitizedFieldMapper.get("auth"));
        Assertions.assertEquals("******", desensitizedFieldMapper.get("access_key"));
        Assertions.assertEquals(
                Collections.singletonList("******"), desensitizedFieldMapper.get("token"));
        Assertions.assertEquals("******", desensitizedFieldMapper.get("secret_key"));
        Assertions.assertEquals(
                "******", ((Map<?, ?>) desensitizedFieldMapper.get("nested")).get("password"));

        Map<?, ?> desensitizedVecFields =
                (Map<?, ?>) findPluginByName(transforms, "Embedding").get("vectorization_fields");
        Assertions.assertEquals("password_vec", desensitizedVecFields.get("password"));
        Assertions.assertEquals(validVectorSpec, desensitizedVecFields.get("token"));
        Assertions.assertEquals(
                Arrays.asList("col_1", validVectorSpec), desensitizedVecFields.get("auth"));
        Map<?, ?> desensitizedEmbeddingCol = (Map<?, ?>) desensitizedVecFields.get("embedding_col");
        Assertions.assertEquals("body_col", desensitizedEmbeddingCol.get("field"));
        Assertions.assertEquals("******", desensitizedEmbeddingCol.get("secret_key"));
        Assertions.assertEquals("******", desensitizedVecFields.get("secret_key"));
    }

    @Test
    public void testConfigDesensitizationExplicitMasksTakePrecedenceInColumnMaps() {
        Map<String, Object> authRow = new LinkedHashMap<>();
        authRow.put("token", "string");
        authRow.put("scope", "string");

        Map<String, Object> schemaFields = new LinkedHashMap<>();
        schemaFields.put("password", "string");
        schemaFields.put("username", "string");
        schemaFields.put("custom_secret", "string");
        schemaFields.put("auth", authRow);

        Map<String, Object> source = new LinkedHashMap<>();
        source.put("schema", Collections.singletonMap("fields", schemaFields));

        Map<String, Object> fieldMapper = new LinkedHashMap<>();
        fieldMapper.put("password", "user_pwd");
        fieldMapper.put("username", "user_name");
        fieldMapper.put("custom_secret", "secret_col");

        Map<String, Object> fieldMapperPlugin = new LinkedHashMap<>();
        fieldMapperPlugin.put("plugin_name", "FieldMapper");
        fieldMapperPlugin.put("field_mapper", fieldMapper);

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("source", Collections.singletonList(source));
        config.put("transform", Collections.singletonList(fieldMapperPlugin));

        Set<String> sensitiveOptions =
                new HashSet<>(ConfigShadeUtils.getLogDesensitizationOptions(null));
        sensitiveOptions.add("schema.fields.password");
        sensitiveOptions.add("schema.fields.auth.token");
        sensitiveOptions.add("field_mapper.password");
        sensitiveOptions.add("custom_secret");

        Map<String, Object> desensitized =
                ConfigBuilder.configDesensitization(config, sensitiveOptions);

        Map<?, ?> desensitizedSource = (Map<?, ?>) ((List<?>) desensitized.get("source")).get(0);
        Map<?, ?> desensitizedFields =
                (Map<?, ?>) ((Map<?, ?>) desensitizedSource.get("schema")).get("fields");
        Assertions.assertEquals("******", desensitizedFields.get("password"));
        Assertions.assertEquals("string", desensitizedFields.get("username"));
        Assertions.assertEquals("******", desensitizedFields.get("custom_secret"));
        Map<?, ?> desensitizedAuthRow = (Map<?, ?>) desensitizedFields.get("auth");
        Assertions.assertEquals("******", desensitizedAuthRow.get("token"));
        Assertions.assertEquals("string", desensitizedAuthRow.get("scope"));

        Map<?, ?> desensitizedFieldMapper =
                (Map<?, ?>)
                        findPluginByName((List<?>) desensitized.get("transform"), "FieldMapper")
                                .get("field_mapper");
        Assertions.assertEquals("******", desensitizedFieldMapper.get("password"));
        Assertions.assertEquals("user_name", desensitizedFieldMapper.get("username"));
        Assertions.assertEquals("******", desensitizedFieldMapper.get("custom_secret"));
    }

    @Test
    public void testConfigDesensitizationPreservesColumnMappingsInTransforms() {
        Config hoconConfig =
                ConfigFactory.parseString(
                        "source {\n"
                                + "  Kafka {\n"
                                + "    password = \"real-kafka-secret\"\n"
                                + "    schema {\n"
                                + "      fields {\n"
                                + "        password = \"string\"\n"
                                + "        username = \"string\"\n"
                                + "      }\n"
                                + "    }\n"
                                + "  }\n"
                                + "}\n"
                                + "transform {\n"
                                + "  FieldMapper {\n"
                                + "    field_mapper {\n"
                                + "      password = \"user_pwd\"\n"
                                + "      username = \"user_name\"\n"
                                + "      token = \"auth_token\"\n"
                                + "    }\n"
                                + "    table_transform = [\n"
                                + "      {\n"
                                + "        table_path = \"db.users\"\n"
                                + "        field_mapper {\n"
                                + "          secret_key = \"sk_col\"\n"
                                + "        }\n"
                                + "      }\n"
                                + "    ]\n"
                                + "  }\n"
                                + "  Copy {\n"
                                + "    fields {\n"
                                + "      password = \"password_copy\"\n"
                                + "      access_key = \"ak_copy\"\n"
                                + "    }\n"
                                + "  }\n"
                                + "  Metadata {\n"
                                + "    metadata_fields {\n"
                                + "      token = \"EventTime\"\n"
                                + "    }\n"
                                + "  }\n"
                                + "  Embedding {\n"
                                + "    token = \"real-embedding-token\"\n"
                                + "    vectorization_fields {\n"
                                + "      password = \"password_vec\"\n"
                                + "    }\n"
                                + "  }\n"
                                + "}\n");

        Map<String, Object> desensitized =
                ConfigBuilder.configDesensitization(
                        hoconConfig.root().unwrapped(),
                        ConfigShadeUtils.getLogDesensitizationOptions(hoconConfig));

        Map<?, ?> kafka = findPluginByName((List<?>) desensitized.get("source"), "Kafka");
        Assertions.assertEquals("******", kafka.get("password"));
        Map<?, ?> kafkaFields = (Map<?, ?>) ((Map<?, ?>) kafka.get("schema")).get("fields");
        Assertions.assertEquals("string", kafkaFields.get("password"));
        Assertions.assertEquals("string", kafkaFields.get("username"));

        List<?> transforms = (List<?>) desensitized.get("transform");
        Map<?, ?> fieldMapperPlugin = findPluginByName(transforms, "FieldMapper");
        Map<?, ?> fieldMapper = (Map<?, ?>) fieldMapperPlugin.get("field_mapper");
        Assertions.assertEquals("user_pwd", fieldMapper.get("password"));
        Assertions.assertEquals("user_name", fieldMapper.get("username"));
        Assertions.assertEquals("auth_token", fieldMapper.get("token"));

        Map<?, ?> tableTransform =
                (Map<?, ?>) ((List<?>) fieldMapperPlugin.get("table_transform")).get(0);
        Map<?, ?> tableFieldMapper = (Map<?, ?>) tableTransform.get("field_mapper");
        Assertions.assertEquals("sk_col", tableFieldMapper.get("secret_key"));

        Map<?, ?> copyFields = (Map<?, ?>) findPluginByName(transforms, "Copy").get("fields");
        Assertions.assertEquals("password_copy", copyFields.get("password"));
        Assertions.assertEquals("ak_copy", copyFields.get("access_key"));

        Map<?, ?> metadataFields =
                (Map<?, ?>) findPluginByName(transforms, "Metadata").get("metadata_fields");
        Assertions.assertEquals("EventTime", metadataFields.get("token"));

        Map<?, ?> embedding = findPluginByName(transforms, "Embedding");
        Assertions.assertEquals("******", embedding.get("token"));
        Map<?, ?> vecFields = (Map<?, ?>) embedding.get("vectorization_fields");
        Assertions.assertEquals("password_vec", vecFields.get("password"));

        // Ensure similarly named nested maps outside allowed paths are still masked.
        Map<String, Object> nestedSecret = new LinkedHashMap<>();
        nestedSecret.put("password", "must-stay-masked");
        Map<String, Object> sourceWithNestedFieldMapper = new LinkedHashMap<>();
        sourceWithNestedFieldMapper.put("field_mapper", nestedSecret);
        Map<String, Object> guardedConfig = new LinkedHashMap<>();
        guardedConfig.put("source", Collections.singletonList(sourceWithNestedFieldMapper));
        Map<String, Object> guardedResult =
                ConfigBuilder.configDesensitization(
                        guardedConfig, ConfigShadeUtils.getLogDesensitizationOptions(null));
        Map<?, ?> guardedSource = (Map<?, ?>) ((List<?>) guardedResult.get("source")).get(0);
        Assertions.assertEquals(
                "******", ((Map<?, ?>) guardedSource.get("field_mapper")).get("password"));
    }

    @Test
    public void testConfigDesensitizationScopesExemptionsToRecognizedOwners() {
        Map<String, Object> schemaLikeFields = new LinkedHashMap<>();
        schemaLikeFields.put("password", "string");
        schemaLikeFields.put("token", "bigint");
        Map<String, Object> schemaLikeMap = Collections.singletonMap("fields", schemaLikeFields);

        Map<String, Object> columnLikeMap = new LinkedHashMap<>();
        columnLikeMap.put("password", "user_pwd");
        columnLikeMap.put("token", "auth_token");

        // Unrelated nested payload map reusing schema.fields, direct connector fields map,
        // non-list tables_configs map, and recognized table_list schema.fields.
        Map<String, Object> httpSource = new LinkedHashMap<>();
        httpSource.put("plugin_name", "Http");
        httpSource.put("payload", Collections.singletonMap("schema", schemaLikeMap));
        httpSource.put("fields", schemaLikeFields);
        httpSource.put("tables_configs", Collections.singletonMap("schema", schemaLikeMap));
        httpSource.put(
                "table_list",
                Collections.singletonList(Collections.singletonMap("schema", schemaLikeMap)));

        // Sink with both recognized schema.fields and unrelated nested body.schema.fields.
        Map<String, Object> sink = new LinkedHashMap<>();
        sink.put("plugin_name", "TableStore");
        sink.put("schema", schemaLikeMap);
        sink.put("body", Collections.singletonMap("schema", schemaLikeMap));

        // Unrelated transform plugin reusing schema.fields and column-mapping option names.
        Map<String, Object> sqlTransform = new LinkedHashMap<>();
        sqlTransform.put("plugin_name", "Sql");
        sqlTransform.put("schema", schemaLikeMap);
        sqlTransform.put("fields", columnLikeMap);
        sqlTransform.put("field_mapper", columnLikeMap);
        sqlTransform.put("metadata_fields", columnLikeMap);
        sqlTransform.put("vectorization_fields", columnLikeMap);

        // Copy transform with a field_mapper option it does not own.
        Map<String, Object> copyTransform = new LinkedHashMap<>();
        copyTransform.put("plugin_name", "Copy");
        copyTransform.put("field_mapper", columnLikeMap);

        // Transform missing plugin_name must fail closed.
        Map<String, Object> unnamedTransform = new LinkedHashMap<>();
        unnamedTransform.put("fields", columnLikeMap);

        Map<String, Object> env = new LinkedHashMap<>();
        env.put("schema", schemaLikeMap);

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("env", env);
        config.put("schema", schemaLikeMap);
        config.put("source", Collections.singletonList(httpSource));
        config.put("transform", Arrays.asList(sqlTransform, copyTransform, unnamedTransform));
        config.put("sink", Collections.singletonList(sink));

        Map<String, Object> desensitized =
                ConfigBuilder.configDesensitization(
                        config, ConfigShadeUtils.getLogDesensitizationOptions(null));

        // Root-level and env schema.fields stay masked.
        Map<?, ?> rootFields = (Map<?, ?>) ((Map<?, ?>) desensitized.get("schema")).get("fields");
        Assertions.assertEquals("******", rootFields.get("password"));
        Assertions.assertEquals("******", rootFields.get("token"));
        Map<?, ?> envFields =
                (Map<?, ?>)
                        ((Map<?, ?>) ((Map<?, ?>) desensitized.get("env")).get("schema"))
                                .get("fields");
        Assertions.assertEquals("******", envFields.get("password"));
        Assertions.assertEquals("******", envFields.get("token"));

        // Source payload.schema.fields, source.fields, and non-list tables_configs stay masked,
        // while recognized table_list[].schema.fields is preserved.
        Map<?, ?> desensitizedSource = (Map<?, ?>) ((List<?>) desensitized.get("source")).get(0);
        Map<?, ?> payloadFields =
                (Map<?, ?>)
                        ((Map<?, ?>) ((Map<?, ?>) desensitizedSource.get("payload")).get("schema"))
                                .get("fields");
        Assertions.assertEquals("******", payloadFields.get("password"));
        Assertions.assertEquals("******", payloadFields.get("token"));
        Map<?, ?> sourceDirectFields = (Map<?, ?>) desensitizedSource.get("fields");
        Assertions.assertEquals("******", sourceDirectFields.get("password"));
        Assertions.assertEquals("******", sourceDirectFields.get("token"));
        Map<?, ?> mapTablesConfigsFields =
                (Map<?, ?>)
                        ((Map<?, ?>)
                                        ((Map<?, ?>) desensitizedSource.get("tables_configs"))
                                                .get("schema"))
                                .get("fields");
        Assertions.assertEquals("******", mapTablesConfigsFields.get("password"));
        Assertions.assertEquals("******", mapTablesConfigsFields.get("token"));
        Map<?, ?> tableListFields =
                (Map<?, ?>)
                        ((Map<?, ?>)
                                        ((Map<?, ?>)
                                                        ((List<?>)
                                                                        desensitizedSource.get(
                                                                                "table_list"))
                                                                .get(0))
                                                .get("schema"))
                                .get("fields");
        Assertions.assertEquals("string", tableListFields.get("password"));
        Assertions.assertEquals("bigint", tableListFields.get("token"));

        // Sink recognized schema.fields is preserved while nested body.schema.fields stays masked.
        Map<?, ?> desensitizedSink = (Map<?, ?>) ((List<?>) desensitized.get("sink")).get(0);
        Map<?, ?> sinkSchemaFields =
                (Map<?, ?>) ((Map<?, ?>) desensitizedSink.get("schema")).get("fields");
        Assertions.assertEquals("string", sinkSchemaFields.get("password"));
        Assertions.assertEquals("bigint", sinkSchemaFields.get("token"));
        Map<?, ?> sinkBodyFields =
                (Map<?, ?>)
                        ((Map<?, ?>) ((Map<?, ?>) desensitizedSink.get("body")).get("schema"))
                                .get("fields");
        Assertions.assertEquals("******", sinkBodyFields.get("password"));
        Assertions.assertEquals("******", sinkBodyFields.get("token"));

        // Unrelated transforms and unnamed transforms stay masked.
        List<?> transforms = (List<?>) desensitized.get("transform");
        Map<?, ?> desensitizedSql = (Map<?, ?>) transforms.get(0);
        Assertions.assertEquals(
                "******",
                ((Map<?, ?>) ((Map<?, ?>) desensitizedSql.get("schema")).get("fields"))
                        .get("password"));
        Assertions.assertEquals(
                "******", ((Map<?, ?>) desensitizedSql.get("fields")).get("password"));
        Assertions.assertEquals(
                "******", ((Map<?, ?>) desensitizedSql.get("field_mapper")).get("password"));
        Assertions.assertEquals(
                "******", ((Map<?, ?>) desensitizedSql.get("metadata_fields")).get("token"));
        Assertions.assertEquals(
                "******",
                ((Map<?, ?>) desensitizedSql.get("vectorization_fields")).get("password"));

        Map<?, ?> desensitizedCopy = (Map<?, ?>) transforms.get(1);
        Assertions.assertEquals(
                "******", ((Map<?, ?>) desensitizedCopy.get("field_mapper")).get("password"));

        Map<?, ?> desensitizedUnnamed = (Map<?, ?>) transforms.get(2);
        Assertions.assertEquals(
                "******", ((Map<?, ?>) desensitizedUnnamed.get("fields")).get("password"));
    }

    private static Map<?, ?> findPluginByName(List<?> plugins, String pluginName) {
        return plugins.stream()
                .map(Map.class::cast)
                .filter(plugin -> pluginName.equals(plugin.get("plugin_name")))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Plugin not found in config: " + pluginName));
    }

    private static void assertWhitespacePaddedKeys(Config config) {
        Map<?, ?> fields =
                config.getConfigList("source")
                        .get(0)
                        .getConfig("schema")
                        .getConfig("fields")
                        .root()
                        .unwrapped();

        Assertions.assertEquals(4, fields.size());
        Assertions.assertEquals("trimmed", fields.get("padded"));
        Assertions.assertFalse(fields.containsKey("  padded  "));
        Assertions.assertEquals("dotted", fields.get("job.mode"));
        Assertions.assertEquals("regex", fields.get("  ^t_nova_.*$  "));
        Assertions.assertFalse(fields.containsKey("^t_nova_.*$"));
        Assertions.assertEquals("literal", fields.get("  ${FOO}  "));
        Assertions.assertFalse(fields.containsKey("${FOO}"));
    }

    private static void assertLiteralSchemaFields(Config config) {
        Assertions.assertEquals(
                literalSchemaFields(),
                config.getConfigList("source")
                        .get(0)
                        .getConfig("schema")
                        .getConfig("fields")
                        .root()
                        .unwrapped());
    }

    private static Map<String, Object> literalSchemaFields() {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("^t_nova_.*$", "string");
        fields.put("a:b", "long");
        fields.put("${FOO}", "boolean");
        fields.put("a\"b\\c", "int");
        return fields;
    }

    /** Quotes literal field keys while leaving the optional value substitution active. */
    private static Path writeLiteralKeyConfigFile(Path tempDir, boolean withJobNamePlaceholder)
            throws IOException {
        StringBuilder content = new StringBuilder();
        content.append("env {\n");
        content.append("  job.mode = BATCH\n");
        if (withJobNamePlaceholder) {
            content.append("  job.name = ${jobName}\n");
        }
        content.append("}\n");
        content.append("source {\n  FakeSource {\n    schema {\n");
        content.append("  fields {\n");
        for (Map.Entry<String, Object> field : literalSchemaFields().entrySet()) {
            content.append(literalKeyLine(field.getKey(), (String) field.getValue()));
        }
        content.append("  }\n");
        content.append("    }\n  }\n}\nsink { Console {} }\n");

        Path configFile = tempDir.resolve("literal_path_keys.conf");
        Files.write(configFile, content.toString().getBytes(StandardCharsets.UTF_8));
        return configFile;
    }

    private static String literalKeyLine(String key, String type) {
        return "    " + ConfigUtil.quoteString(key) + " = " + type + "\n";
    }

    @Test
    void testDuplicateKeyThrowsException() {
        List<String> variables = Arrays.asList("jobName=value1", "jobName=value2");

        Assertions.assertThrows(
                ConfigCheckException.class, () -> ConfigBuilder.extractUserVariables(variables));
    }

    @Test
    void testUserKeyValueTrimmed() {
        List<String> variables = Arrays.asList("k1= , k2=v2".split(","));
        Map<String, String> userConfigMap = ConfigBuilder.extractUserVariables(variables);

        Assertions.assertTrue(userConfigMap.get("k1").isEmpty());
        Assertions.assertTrue(userConfigMap.containsKey("k2"));
        Assertions.assertFalse(userConfigMap.containsKey(" k2"));
    }

    @Test
    void testUserEmptyKeyThrowsConfigCheckException() {
        List<String> variables = Arrays.asList(" =v1 , k2=v2".split(","));

        Assertions.assertThrows(
                ConfigCheckException.class, () -> ConfigBuilder.extractUserVariables(variables));
    }
}
