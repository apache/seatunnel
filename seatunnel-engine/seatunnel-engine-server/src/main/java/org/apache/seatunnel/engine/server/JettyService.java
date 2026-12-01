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

package org.apache.seatunnel.engine.server;

import org.apache.seatunnel.shade.org.eclipse.jetty.server.Server;
import org.apache.seatunnel.shade.org.eclipse.jetty.server.ServerConnector;
import org.apache.seatunnel.shade.org.eclipse.jetty.servlet.DefaultServlet;
import org.apache.seatunnel.shade.org.eclipse.jetty.servlet.FilterHolder;
import org.apache.seatunnel.shade.org.eclipse.jetty.servlet.ServletContextHandler;
import org.apache.seatunnel.shade.org.eclipse.jetty.servlet.ServletHolder;
import org.apache.seatunnel.shade.org.eclipse.jetty.util.ssl.SslContextFactory;

import org.apache.seatunnel.engine.common.config.SeaTunnelConfig;
import org.apache.seatunnel.engine.common.config.SeaTunnelProperties;
import org.apache.seatunnel.engine.common.config.server.HttpConfig;
import org.apache.seatunnel.engine.server.rest.filter.BasicAuthFilter;
import org.apache.seatunnel.engine.server.rest.filter.BrandingAssetFilter;
import org.apache.seatunnel.engine.server.rest.filter.ExceptionHandlingFilter;
import org.apache.seatunnel.engine.server.rest.filter.WebUiFragmentRedirectFilter;
import org.apache.seatunnel.engine.server.rest.servlet.AllLogNameServlet;
import org.apache.seatunnel.engine.server.rest.servlet.AllNodeLogServlet;
import org.apache.seatunnel.engine.server.rest.servlet.CheckpointHistoryServlet;
import org.apache.seatunnel.engine.server.rest.servlet.CheckpointOverviewServlet;
import org.apache.seatunnel.engine.server.rest.servlet.CurrentNodeLogServlet;
import org.apache.seatunnel.engine.server.rest.servlet.EncryptConfigServlet;
import org.apache.seatunnel.engine.server.rest.servlet.FinishedJobsServlet;
import org.apache.seatunnel.engine.server.rest.servlet.JobInfoServlet;
import org.apache.seatunnel.engine.server.rest.servlet.LoggersServlet;
import org.apache.seatunnel.engine.server.rest.servlet.MetricsServlet;
import org.apache.seatunnel.engine.server.rest.servlet.OptionRulesServlet;
import org.apache.seatunnel.engine.server.rest.servlet.OverviewServlet;
import org.apache.seatunnel.engine.server.rest.servlet.PendingJobsServlet;
import org.apache.seatunnel.engine.server.rest.servlet.RealtimeMetricsServlet;
import org.apache.seatunnel.engine.server.rest.servlet.RunningJobsServlet;
import org.apache.seatunnel.engine.server.rest.servlet.RunningThreadsServlet;
import org.apache.seatunnel.engine.server.rest.servlet.StopJobServlet;
import org.apache.seatunnel.engine.server.rest.servlet.StopJobsServlet;
import org.apache.seatunnel.engine.server.rest.servlet.SubmitJobByUploadFileServlet;
import org.apache.seatunnel.engine.server.rest.servlet.SubmitJobServlet;
import org.apache.seatunnel.engine.server.rest.servlet.SubmitJobsServlet;
import org.apache.seatunnel.engine.server.rest.servlet.SystemMonitoringServlet;
import org.apache.seatunnel.engine.server.rest.servlet.ThreadDumpServlet;
import org.apache.seatunnel.engine.server.rest.servlet.UpdateTagsServlet;
import org.apache.seatunnel.engine.server.rest.servlet.WorkerResourceServlet;

import com.hazelcast.spi.impl.NodeEngineImpl;
import lombok.extern.slf4j.Slf4j;
import shade.org.apache.commons.lang3.StringUtils;

import javax.servlet.DispatcherType;
import javax.servlet.MultipartConfigElement;

import java.io.File;
import java.io.IOException;
import java.net.DatagramSocket;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.file.Path;
import java.util.EnumSet;

import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_CHECKPOINT_HISTORY;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_CHECKPOINT_OVERVIEW;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_ENCRYPT_CONFIG;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_FINISHED_JOBS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_GET_ALL_LOG_NAME;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_JOB_INFO;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_LOG;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_LOGGERS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_LOGS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_METRICS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_OPEN_METRICS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_OPTION_RULES;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_OVERVIEW;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_PENDING_JOBS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_REALTIME_METRICS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_RUNNING_JOB;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_RUNNING_JOBS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_RUNNING_JOBS_SUMMARY;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_RUNNING_THREADS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_STOP_JOB;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_STOP_JOBS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_SUBMIT_JOB;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_SUBMIT_JOBS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_SUBMIT_JOB_BY_UPLOAD_FILE;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_SYSTEM_MONITORING_INFORMATION;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_THREAD_DUMP;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_UPDATE_TAGS;
import static org.apache.seatunnel.engine.server.rest.RestConstant.REST_URL_WORKER_RESOURCES;

/** The Jetty service for SeaTunnel engine server. */
@Slf4j
public class JettyService {

    private NodeEngineImpl nodeEngine;
    private SeaTunnelConfig seaTunnelConfig;
    private final ServerConnector httpConnector;
    Server server;

    public JettyService(NodeEngineImpl nodeEngine, SeaTunnelConfig seaTunnelConfig) {
        this.nodeEngine = nodeEngine;
        this.seaTunnelConfig = seaTunnelConfig;
        HttpConfig httpConfig = seaTunnelConfig.getEngineConfig().getHttpConfig();
        this.server = new Server();

        if (httpConfig.isEnabled()) {
            int port = httpConfig.getPort();
            if (httpConfig.isEnableDynamicPort()) {
                port = chooseAppropriatePort(port, httpConfig.getPortRange());
            }
            // LogService and LoggerLevelService must resolve each member's own connector:
            // multiple members can share the same HttpConfig.
            httpConnector = new ServerConnector(server);
            httpConnector.setPort(port);
            server.addConnector(httpConnector);
        } else {
            httpConnector = null;
        }

        if (httpConfig.isEnableHttps()) {
            // Enable https
            enableHttps(server, seaTunnelConfig);
        }
    }

    /**
     * Returns this node's bound HTTP port. Before binding, or when HTTP is disabled, retains the
     * configured-port fallback.
     */
    public int getHttpPort() {
        int boundPort = httpConnector == null ? -1 : httpConnector.getLocalPort();
        return boundPort > 0
                ? boundPort
                : seaTunnelConfig.getEngineConfig().getHttpConfig().getPort();
    }

    public void enableHttps(Server server, SeaTunnelConfig seaTunnelConfig) {

        HttpConfig httpConfig = seaTunnelConfig.getEngineConfig().getHttpConfig();
        int httpsPort = httpConfig.getHttpsPort();
        String keyStorePath = httpConfig.getKeyStorePath();
        String keyStorePassword = httpConfig.getKeyStorePassword();
        String keyManagerPassword = httpConfig.getKeyManagerPassword();
        String trustStorePath = httpConfig.getTrustStorePath();
        String trustStorePassword = httpConfig.getTrustStorePassword();

        SslContextFactory.Server sslContextFactory = new SslContextFactory.Server();

        sslContextFactory.setKeyStorePath(keyStorePath);
        sslContextFactory.setKeyStorePassword(keyStorePassword);
        sslContextFactory.setKeyManagerPassword(keyManagerPassword);

        if (StringUtils.isNotBlank(trustStorePath) && StringUtils.isNotBlank(trustStorePassword)) {
            sslContextFactory.setTrustStorePath(trustStorePath);
            sslContextFactory.setTrustStorePassword(trustStorePassword);
            sslContextFactory.setNeedClientAuth(true);
            log.info("SeaTunnel REST service will start with mutual auth");
        }

        ServerConnector sslConnector = new ServerConnector(server, sslContextFactory);
        sslConnector.setPort(httpsPort);
        server.addConnector(sslConnector);
        log.info("SeaTunnel REST service will start on https port {}", httpsPort);
    }

    private static long toBytes(int megabytes) {
        // Jetty reads a negative limit as unlimited, which is what this server did before the
        // limit became configurable. Keep that available instead of scaling it into bytes.
        return megabytes <= 0 ? -1L : megabytes * 1024L * 1024L;
    }

    /**
     * Static file servlet for {@code <configDir>/branding/}. It is mapped on {@code /branding/*}
     * with {@code pathInfoOnly}, so its base is the branding folder itself and nothing else in the
     * config directory can be reached. Files are never cached and directories are not listed.
     */
    static ServletHolder createBrandingServlet(File configDir) {
        ServletHolder holder = new ServletHolder("branding", DefaultServlet.class);
        holder.setInitParameter("resourceBase", realBrandingDir(configDir).toUri().toString());
        holder.setInitParameter("pathInfoOnly", "true");
        holder.setInitParameter("dirAllowed", "false");
        holder.setInitParameter("welcomeServlets", "false");
        holder.setInitParameter("cacheControl", "no-cache");
        holder.setInitParameter("useFileMappedBuffer", "false");
        return holder;
    }

    /**
     * The branding folder with every symlink resolved (for example {@code /opt/seatunnel ->
     * /opt/seatunnel-<version>}): Jetty answers 404 for files whose path goes through a symlink.
     * {@code Path#toRealPath} is used because {@code File#getCanonicalFile} does not follow
     * symlinks on Windows. A folder that does not exist yet is resolved through its parent, so it
     * can be created later without a restart.
     */
    private static Path realBrandingDir(File configDir) {
        Path brandingDir = configDir.toPath().resolve("branding");
        try {
            return brandingDir.toRealPath();
        } catch (IOException e) {
            try {
                return configDir.toPath().toRealPath().resolve("branding");
            } catch (IOException ignored) {
                return brandingDir.toAbsolutePath();
            }
        }
    }

    public void createJettyServer() {

        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.SESSIONS);
        context.setContextPath(seaTunnelConfig.getEngineConfig().getHttpConfig().getContextPath());

        // Add exception handling filter
        FilterHolder exceptionFilterHolder = new FilterHolder(new ExceptionHandlingFilter());
        context.addFilter(exceptionFilterHolder, "/*", EnumSet.of(DispatcherType.REQUEST));

        // Add basic authentication filter if enabled
        HttpConfig httpConfig = seaTunnelConfig.getEngineConfig().getHttpConfig();
        if (httpConfig.isEnableBasicAuth()) {
            log.info("Basic authentication is enabled for web UI");
            FilterHolder basicAuthFilterHolder = new FilterHolder(new BasicAuthFilter(httpConfig));
            context.addFilter(basicAuthFilterHolder, "/*", EnumSet.of(DispatcherType.REQUEST));
        }

        ServletHolder defaultServlet = new ServletHolder("default", DefaultServlet.class);
        URL uiResource = JettyService.class.getClassLoader().getResource("ui");
        if (uiResource != null) {
            defaultServlet.setInitParameter("resourceBase", uiResource.toExternalForm());
            // The Web UI route lives in the URL fragment. Clients that escape a whole URL send that
            // fragment as part of the path, which matches no static resource, so restore it instead
            // of answering with the Jetty 404 page. Only a node that serves the UI needs this.
            FilterHolder webUiFragmentRedirectHolder =
                    new FilterHolder(new WebUiFragmentRedirectFilter());
            context.addFilter(
                    webUiFragmentRedirectHolder, "/*", EnumSet.of(DispatcherType.REQUEST));
        } else {
            log.warn("UI resources not found in classpath");
        }

        context.addServlet(defaultServlet, "/");

        // Optional UI branding: serves <seatunnel.home>/config/branding/ (branding.json plus the
        // logo and favicon files it names). A missing folder just answers 404 and the UI keeps
        // its default look.
        File configDir =
                new File(
                        System.getProperty(SeaTunnelProperties.SEATUNNEL_HOME.getName(), ""),
                        "config");
        context.addFilter(
                new FilterHolder(new BrandingAssetFilter()),
                "/branding/*",
                EnumSet.of(DispatcherType.REQUEST));
        context.addServlet(createBrandingServlet(configDir), "/branding/*");

        ServletHolder overviewHolder = new ServletHolder(new OverviewServlet(nodeEngine));
        ServletHolder runningJobsHolder = new ServletHolder(new RunningJobsServlet(nodeEngine));
        ServletHolder pendingJobsHolder = new ServletHolder(new PendingJobsServlet(nodeEngine));
        ServletHolder finishedJobsHolder = new ServletHolder(new FinishedJobsServlet(nodeEngine));
        ServletHolder systemMonitoringHolder =
                new ServletHolder(new SystemMonitoringServlet(nodeEngine));
        ServletHolder workerResourceHolder =
                new ServletHolder(new WorkerResourceServlet(nodeEngine));
        ServletHolder jobInfoHolder = new ServletHolder(new JobInfoServlet(nodeEngine));
        ServletHolder threadDumpHolder = new ServletHolder(new ThreadDumpServlet(nodeEngine));

        ServletHolder submitJobHolder = new ServletHolder(new SubmitJobServlet(nodeEngine));
        ServletHolder submitJobByUploadFileHolder =
                new ServletHolder(new SubmitJobByUploadFileServlet(nodeEngine));

        ServletHolder submitJobsHolder = new ServletHolder(new SubmitJobsServlet(nodeEngine));
        ServletHolder stopJobHolder = new ServletHolder(new StopJobServlet(nodeEngine));
        ServletHolder stopJobsHolder = new ServletHolder(new StopJobsServlet(nodeEngine));
        ServletHolder encryptConfigHolder = new ServletHolder(new EncryptConfigServlet(nodeEngine));
        ServletHolder updateTagsHandler = new ServletHolder(new UpdateTagsServlet(nodeEngine));

        ServletHolder runningThreadsHolder =
                new ServletHolder(new RunningThreadsServlet(nodeEngine));

        ServletHolder allNodeLogServletHolder =
                new ServletHolder(new AllNodeLogServlet(nodeEngine));
        ServletHolder currentNodeLogServlet =
                new ServletHolder(new CurrentNodeLogServlet(nodeEngine));
        ServletHolder allLogNameServlet = new ServletHolder(new AllLogNameServlet(nodeEngine));
        ServletHolder loggersServlet = new ServletHolder(new LoggersServlet(nodeEngine));

        ServletHolder metricsServlet = new ServletHolder(new MetricsServlet(nodeEngine));
        ServletHolder realtimeMetricsServlet =
                new ServletHolder(new RealtimeMetricsServlet(nodeEngine));
        ServletHolder optionRulesHolder = new ServletHolder(new OptionRulesServlet(nodeEngine));
        ServletHolder checkpointOverviewHolder =
                new ServletHolder(new CheckpointOverviewServlet(nodeEngine));
        ServletHolder checkpointHistoryHolder =
                new ServletHolder(new CheckpointHistoryServlet(nodeEngine));

        context.addServlet(overviewHolder, convertUrlToPath(REST_URL_OVERVIEW));
        context.addServlet(runningJobsHolder, convertUrlToPath(REST_URL_RUNNING_JOBS));
        context.addServlet(runningJobsHolder, convertUrlToPath(REST_URL_RUNNING_JOBS_SUMMARY));
        context.addServlet(pendingJobsHolder, convertUrlToPath(REST_URL_PENDING_JOBS));
        context.addServlet(finishedJobsHolder, convertUrlToPath(REST_URL_FINISHED_JOBS));
        context.addServlet(
                systemMonitoringHolder, convertUrlToPath(REST_URL_SYSTEM_MONITORING_INFORMATION));
        context.addServlet(workerResourceHolder, convertUrlToPath(REST_URL_WORKER_RESOURCES));
        context.addServlet(jobInfoHolder, convertUrlToPath(REST_URL_JOB_INFO));
        context.addServlet(jobInfoHolder, convertUrlToPath(REST_URL_RUNNING_JOB));
        context.addServlet(threadDumpHolder, convertUrlToPath(REST_URL_THREAD_DUMP));
        // Bound the upload: the whole part is buffered by Jetty and then read into a String, so an
        // unbounded body lets a single request fill the temp directory and exhaust the master heap.
        long maxFileSize = toBytes(httpConfig.getUploadMaxFileSizeMb());
        long maxRequestSize = toBytes(httpConfig.getUploadMaxRequestSizeMb());
        MultipartConfigElement multipartConfigElement =
                new MultipartConfigElement("", maxFileSize, maxRequestSize, 0);
        submitJobByUploadFileHolder.getRegistration().setMultipartConfig(multipartConfigElement);
        context.addServlet(
                submitJobByUploadFileHolder, convertUrlToPath(REST_URL_SUBMIT_JOB_BY_UPLOAD_FILE));
        context.addServlet(submitJobHolder, convertUrlToPath(REST_URL_SUBMIT_JOB));
        context.addServlet(submitJobsHolder, convertUrlToPath(REST_URL_SUBMIT_JOBS));
        context.addServlet(stopJobHolder, convertUrlToPath(REST_URL_STOP_JOB));
        context.addServlet(stopJobsHolder, convertUrlToPath(REST_URL_STOP_JOBS));
        context.addServlet(encryptConfigHolder, convertUrlToPath(REST_URL_ENCRYPT_CONFIG));
        context.addServlet(updateTagsHandler, convertUrlToPath(REST_URL_UPDATE_TAGS));

        context.addServlet(runningThreadsHolder, convertUrlToPath(REST_URL_RUNNING_THREADS));

        context.addServlet(allNodeLogServletHolder, convertUrlToPath(REST_URL_LOGS));
        context.addServlet(currentNodeLogServlet, convertUrlToPath(REST_URL_LOG));
        context.addServlet(allLogNameServlet, convertUrlToPath(REST_URL_GET_ALL_LOG_NAME));
        context.addServlet(loggersServlet, convertUrlToPath(REST_URL_LOGGERS));
        context.addServlet(metricsServlet, convertUrlToPath(REST_URL_METRICS));
        context.addServlet(metricsServlet, convertUrlToPath(REST_URL_OPEN_METRICS));
        context.addServlet(realtimeMetricsServlet, convertUrlToPath(REST_URL_REALTIME_METRICS));
        context.addServlet(optionRulesHolder, convertUrlToPath(REST_URL_OPTION_RULES));
        context.addServlet(
                checkpointOverviewHolder, convertUrlToPath(REST_URL_CHECKPOINT_OVERVIEW));
        context.addServlet(checkpointHistoryHolder, convertUrlToPath(REST_URL_CHECKPOINT_HISTORY));

        server.setHandler(context);

        try {
            server.start();
            if (httpConnector != null) {
                log.info("SeaTunnel REST service started on http port {}", getHttpPort());
            }
        } catch (Exception e) {
            log.error("Jetty server start failed", e);
            throw new RuntimeException(e);
        }
    }

    public void shutdownJettyServer() {
        try {
            server.stop();
        } catch (Exception e) {
            log.error("Jetty server stop failed", e);
            throw new RuntimeException(e);
        }
    }

    private static String convertUrlToPath(String url) {
        return url + "/*";
    }

    public int chooseAppropriatePort(int initialPort, int portRange) {
        int port = initialPort;

        while (port <= initialPort + portRange) {
            if (!isPortInUse(port)) {
                return port;
            }
            port++;
        }

        throw new RuntimeException("Jetty failed to start, No available port found in the range!");
    }

    private boolean isPortInUse(int port) {
        try (ServerSocket ss = new ServerSocket(port);
                DatagramSocket ds = new DatagramSocket(port)) {
            return false;
        } catch (IOException e) {
            return true;
        }
    }
}
