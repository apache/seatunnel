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

package org.apache.seatunnel.connectors.seatunnel.paimon.catalog;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonBaseOptions;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonConfig;
import org.apache.seatunnel.connectors.seatunnel.paimon.config.PaimonHadoopConfiguration;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorErrorCode;
import org.apache.seatunnel.connectors.seatunnel.paimon.exception.PaimonConnectorException;
import org.apache.seatunnel.connectors.seatunnel.paimon.security.PaimonSecurityContext;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.privilege.PrivilegedCatalog;

import lombok.extern.slf4j.Slf4j;

import java.io.Serializable;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

@Slf4j
public class PaimonCatalogLoader implements Serializable {
    /** hdfs uri is required */
    private static final String HDFS_DEF_FS_NAME = "fs.defaultFS";

    private static final String HDFS_PREFIX = "hdfs://";
    private static final String S3A_PREFIX = "s3a://";
    /** ******* Hdfs constants ************* */
    private static final String HDFS_IMPL = "org.apache.hadoop.hdfs.DistributedFileSystem";

    private static final String HDFS_IMPL_KEY = "fs.hdfs.impl";

    private static final String HADOOP_USER_NAME = "hadoop_user_name";

    private String warehouse;
    private PaimonCatalogEnum catalogType;
    private String catalogUri;

    private PaimonHadoopConfiguration paimonHadoopConfiguration;
    protected String user;
    protected String password;
    private final Map<String, String> restOptions;
    private final Map<String, String> restStorageOptions;

    public PaimonCatalogLoader(PaimonConfig paimonConfig) {
        this.warehouse = paimonConfig.getWarehouse();
        this.catalogType = paimonConfig.getCatalogType();
        this.catalogUri = paimonConfig.getCatalogUri();
        this.restStorageOptions =
                catalogType == PaimonCatalogEnum.REST
                        ? loadRestStorageOptions(paimonConfig)
                        : new HashMap<>();
        this.paimonHadoopConfiguration = PaimonSecurityContext.loadHadoopConfig(paimonConfig);
        this.user = paimonConfig.getUser();
        this.password = paimonConfig.getPassword();
        this.restOptions = new HashMap<>(paimonConfig.getRestOptions());
    }

    String getHadoopUserName() {
        return paimonHadoopConfiguration.get(HADOOP_USER_NAME);
    }

    public Catalog loadCatalog() {
        // When using the seatunnel engine, set the current class loader to prevent loading failures
        Thread.currentThread().setContextClassLoader(PaimonCatalogLoader.class.getClassLoader());
        if (catalogType == PaimonCatalogEnum.REST) {
            return loadRestCatalog();
        }
        final Map<String, String> optionsMap = new HashMap<>(1);
        optionsMap.put(CatalogOptions.WAREHOUSE.key(), warehouse);
        optionsMap.put(CatalogOptions.METASTORE.key(), catalogType.getType());
        if (StringUtils.isNotBlank(user) && StringUtils.isNotBlank(password)) {
            optionsMap.put(PaimonBaseOptions.USER.key(), user);
            optionsMap.put(PaimonBaseOptions.PASSWORD.key(), password);
        }
        if (warehouse.startsWith(HDFS_PREFIX)) {
            checkConfiguration(paimonHadoopConfiguration, HDFS_DEF_FS_NAME);
            paimonHadoopConfiguration.set(HDFS_IMPL_KEY, HDFS_IMPL);
            String username = paimonHadoopConfiguration.get(HADOOP_USER_NAME);
            if (StringUtils.isNotBlank(username)) {
                UserGroupInformation.setLoginUser(UserGroupInformation.createRemoteUser(username));
            }
        } else if (warehouse.startsWith(S3A_PREFIX)) {
            optionsMap.putAll(paimonHadoopConfiguration.getPropsWithPrefix(StringUtils.EMPTY));
        }
        if (PaimonCatalogEnum.HIVE.getType().equals(catalogType.getType())) {
            optionsMap.put(CatalogOptions.URI.key(), catalogUri);
            optionsMap.putAll(paimonHadoopConfiguration.getPropsWithPrefix(StringUtils.EMPTY));
        }
        PaimonSecurityContext.shouldEnableKerberos(paimonHadoopConfiguration);
        return createCatalog(optionsMap);
    }

    private Catalog loadRestCatalog() {
        Map<String, String> storageOptions = new HashMap<>(restStorageOptions);
        PaimonSecurityContext.shouldEnableKerberos(paimonHadoopConfiguration);
        if ("kerberos".equals(paimonHadoopConfiguration.get("hadoop.security.authentication"))) {
            storageOptions.put("hadoop.security.authentication", "kerberos");
        }
        Map<String, String> optionsMap = new HashMap<>(storageOptions);
        // RESTCatalog rebuilds its context from options after fetching server configuration.
        storageOptions.forEach((key, value) -> optionsMap.put("hadoop." + key, value));
        optionsMap.put(CatalogOptions.WAREHOUSE.key(), warehouse);
        optionsMap.put(CatalogOptions.METASTORE.key(), catalogType.getType());
        optionsMap.put(CatalogOptions.URI.key(), catalogUri);
        optionsMap.putAll(restOptions);
        if (StringUtils.isNotBlank(user) && StringUtils.isNotBlank(password)) {
            optionsMap.put(PaimonBaseOptions.USER.key(), user);
            optionsMap.put(PaimonBaseOptions.PASSWORD.key(), password);
        }
        return createCatalog(optionsMap);
    }

    private Map<String, String> loadRestStorageOptions(PaimonConfig config) {
        Configuration explicit = new Configuration(false);
        if (StringUtils.isNotBlank(config.getHdfsSitePath())) {
            explicit.addResource(new org.apache.hadoop.fs.Path(config.getHdfsSitePath()));
        }
        if (StringUtils.isNotBlank(config.getHadoopConfPath())) {
            for (String name : new String[] {"core-site.xml", "hdfs-site.xml", "hive-site.xml"}) {
                java.nio.file.Path path = Paths.get(config.getHadoopConfPath(), name);
                if (Files.exists(path)) {
                    explicit.addResource(new org.apache.hadoop.fs.Path(path.toUri()));
                }
            }
        }
        Map<String, String> storage = new HashMap<>();
        for (Map.Entry<String, String> entry : explicit) {
            validateRestStorageKey(entry.getKey());
            storage.put(entry.getKey(), entry.getValue());
        }
        config.getHadoopConfProps()
                .forEach(
                        (key, value) -> {
                            validateRestStorageKey(key);
                            storage.put(key, value);
                        });
        return storage;
    }

    private void validateRestStorageKey(String key) {
        String option = key;
        while (option.startsWith("hadoop.")) {
            option = option.substring("hadoop.".length());
        }
        if (option.equals("uri")
                || option.equals("warehouse")
                || option.equals("metastore")
                || option.equals("token")
                || option.startsWith("token.")
                || option.startsWith("dlf.")) {
            throw new IllegalArgumentException(
                    "REST catalog option is not allowed in Hadoop storage configuration: " + key);
        }
    }

    private Catalog createCatalog(Map<String, String> optionsMap) {
        final Options options = Options.fromMap(optionsMap);
        final CatalogContext catalogContext =
                CatalogContext.create(options, paimonHadoopConfiguration);
        try {
            // If paimon privilege enabled, there will be system tables named user.sys and
            // privilege.sys in the warehouse.
            // It returns a PrivilegedCatalog. Otherwise, it returns a CachingCatalog.
            // If paimon privilege enabled, perform user and password verification accordingly.
            Catalog catalog =
                    PaimonSecurityContext.runSecured(
                            () -> CatalogFactory.createCatalog(catalogContext));
            if (catalog instanceof PrivilegedCatalog
                    && StringUtils.isBlank(user)
                    && StringUtils.isBlank(password)) {
                throw new IllegalArgumentException(
                        "paimon privilege is enabled, user and password is required");
            }
            return catalog;
        } catch (Exception e) {
            throw new PaimonConnectorException(
                    PaimonConnectorErrorCode.LOAD_CATALOG, e.getMessage(), e);
        }
    }

    void checkConfiguration(Configuration configuration, String key) {
        Iterator<Map.Entry<String, String>> entryIterator = configuration.iterator();
        while (entryIterator.hasNext()) {
            Map.Entry<String, String> entry = entryIterator.next();
            if (entry.getKey().equals(key)) {
                if (StringUtils.isBlank(entry.getValue())) {
                    throw new IllegalArgumentException("The value of" + key + " is required");
                }
                return;
            }
        }
        throw new IllegalArgumentException(key + " is required");
    }
}
