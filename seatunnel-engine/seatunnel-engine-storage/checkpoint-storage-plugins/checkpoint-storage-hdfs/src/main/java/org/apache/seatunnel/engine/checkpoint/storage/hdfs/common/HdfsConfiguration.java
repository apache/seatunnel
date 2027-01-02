/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.seatunnel.engine.checkpoint.storage.hdfs.common;

import org.apache.seatunnel.shade.org.apache.commons.lang3.StringUtils;

import org.apache.seatunnel.engine.checkpoint.storage.exception.CheckpointStorageException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.UserGroupInformation;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

import static org.apache.hadoop.fs.CommonConfigurationKeys.HADOOP_USER_GROUP_STATIC_OVERRIDES;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTH_TO_LOCAL;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTH_TO_LOCAL_MECHANISM;
import static org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_GROUP_MAPPING;
import static org.apache.hadoop.fs.FileSystem.FS_DEFAULT_NAME_KEY;

public class HdfsConfiguration extends AbstractConfiguration {

    /** hdfs uri is required */
    private static final String HDFS_DEF_FS_NAME = "fs.defaultFS";
    /** hdfs kerberos principal( is optional) */
    private static final String KERBEROS_PRINCIPAL = "kerberosPrincipal";

    private static final String KERBEROS_KEYTAB_FILE_PATH = "kerberosKeytabFilePath";
    private static final String HADOOP_SECURITY_AUTHENTICATION_KEY =
            "hadoop.security.authentication";

    private static final String KERBEROS_KEY = "kerberos";

    /** ******** Hdfs constants ************* */
    private static final String HDFS_IMPL = "org.apache.hadoop.hdfs.DistributedFileSystem";

    private static final String HDFS_IMPL_KEY = "fs.hdfs.impl";

    private static final String HDFS_SITE_PATH = "hdfs_site_path";

    private static final String SEATUNNEL_HADOOP_PREFIX = "seatunnel.hadoop.";

    @Override
    public Configuration buildConfiguration(Map<String, String> config)
            throws CheckpointStorageException {
        checkConfiguration(config, HDFS_DEF_FS_NAME);
        Configuration hadoopConf = new Configuration();
        if (config.containsKey(HDFS_DEF_FS_NAME)) {
            hadoopConf.set(HDFS_DEF_FS_NAME, config.get(HDFS_DEF_FS_NAME));
        }
        hadoopConf.set(HDFS_IMPL_KEY, HDFS_IMPL);
        hadoopConf.set(FS_DEFAULT_NAME_KEY, config.get(FS_DEFAULT_NAME_KEY));
        if (hasKeytab(config)) {
            hadoopConf.set(HADOOP_SECURITY_AUTHENTICATION_KEY, KERBEROS_KEY);
        }
        if (config.containsKey(HDFS_SITE_PATH)) {
            hadoopConf.addResource(new Path(config.get(HDFS_SITE_PATH)));
        }
        hadoopConf.setBoolean(
                String.format(COMMON_DISABLE_CACHE, HDFS_IMPL_KEY),
                Boolean.parseBoolean(
                        config.getOrDefault(DISABLE_CACHE_KEY, DISABLE_CACHE_DEFAULT_VALUE)));
        //  support other hdfs optional config keys
        config.entrySet().stream()
                .filter(entry -> entry.getKey().startsWith(SEATUNNEL_HADOOP_PREFIX))
                .forEach(
                        entry -> {
                            String key = entry.getKey().replace(SEATUNNEL_HADOOP_PREFIX, "");
                            String value = entry.getValue();
                            hadoopConf.set(key, value);
                        });

        if (hasKeytab(config)) {
            KerberosPolicy.validate(hadoopConf);
        }
        return hadoopConf;
    }

    /** Hadoop shares name rules and group lookup across all users, including keytab logins. */
    private static final class KerberosPolicy {
        private static final Configuration SHARED = new Configuration();

        static {
            // Load core-site.xml from Hadoop's classpath, independent of the first job's loader.
            SHARED.setClassLoader(UserGroupInformation.class.getClassLoader());
            SHARED.set(HADOOP_SECURITY_AUTHENTICATION_KEY, KERBEROS_KEY);
        }

        private static void validate(Configuration client) throws CheckpointStorageException {
            // Check the effective values after both hdfs_site_path and plugin overrides.
            for (Map.Entry<String, String> entry : client) {
                String key = entry.getKey();
                if (isMappingProperty(key) && !Objects.equals(client.get(key), SHARED.get(key))) {
                    throw new CheckpointStorageException(
                            "Conflicting HDFS checkpoint property "
                                    + key
                                    + ". Move this setting to core-site.xml on the engine classpath"
                                    + " and remove the plugin override.");
                }
            }
        }

        private static boolean isMappingProperty(String key) {
            return key.equals(HADOOP_SECURITY_AUTH_TO_LOCAL)
                    || key.equals(HADOOP_SECURITY_AUTH_TO_LOCAL_MECHANISM)
                    || key.equals(HADOOP_SECURITY_GROUP_MAPPING)
                    || key.startsWith(HADOOP_SECURITY_GROUP_MAPPING + ".")
                    || key.startsWith("hadoop.security.groups.")
                    || key.equals(HADOOP_USER_GROUP_STATIC_OVERRIDES);
        }
    }

    private boolean hasKeytab(Map<String, String> config) {
        return StringUtils.isNotBlank(config.get(KERBEROS_PRINCIPAL))
                && StringUtils.isNotBlank(config.get(KERBEROS_KEYTAB_FILE_PATH));
    }

    @Override
    public UserGroupInformation login(Map<String, String> config)
            throws CheckpointStorageException {
        if (!hasKeytab(config)) {
            return null;
        }
        try {
            synchronized (UserGroupInformation.class) {
                // In SIMPLE mode Hadoop returns the current user without reading the keytab.
                // Initialize the default login first and keep client options out of global UGI.
                if (!UserGroupInformation.isSecurityEnabled()) {
                    UserGroupInformation.getLoginUser();
                    UserGroupInformation.setConfiguration(KerberosPolicy.SHARED);
                }
                return UserGroupInformation.loginUserFromKeytabAndReturnUGI(
                        config.get(KERBEROS_PRINCIPAL), config.get(KERBEROS_KEYTAB_FILE_PATH));
            }
        } catch (IOException | RuntimeException e) {
            throw new CheckpointStorageException(
                    "Failed to authenticate HDFS checkpoint client", e);
        }
    }
}
