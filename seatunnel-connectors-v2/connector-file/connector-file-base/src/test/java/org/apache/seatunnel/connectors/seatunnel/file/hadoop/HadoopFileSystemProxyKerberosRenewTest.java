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
package org.apache.seatunnel.connectors.seatunnel.file.hadoop;

import org.apache.seatunnel.connectors.seatunnel.file.config.HadoopConf;

import org.apache.hadoop.security.UserGroupInformation;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.security.PrivilegedExceptionAction;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class HadoopFileSystemProxyKerberosRenewTest {

    private static void set(Object target, String field, Object value) throws Exception {
        Field f = null;
        Class<?> cls = target.getClass();
        while (cls != null) {
            try {
                f = cls.getDeclaredField(field);
                break;
            } catch (NoSuchFieldException ignore) {
                cls = cls.getSuperclass();
            }
        }
        if (f == null) {
            throw new NoSuchFieldException(field);
        }
        f.setAccessible(true);
        f.set(target, value);
    }

    private static Object invoke(Object target, String method) throws Exception {
        Method m = null;
        Class<?> cls = target.getClass();
        while (cls != null) {
            try {
                m = cls.getDeclaredMethod(method, java.security.PrivilegedExceptionAction.class);
                break;
            } catch (NoSuchMethodException ignore) {
                cls = cls.getSuperclass();
            }
        }
        if (m == null) {
            throw new NoSuchMethodException(method);
        }
        m.setAccessible(true);
        // call doAsPrivileged with a no-op action returning null
        return m.invoke(target, (java.security.PrivilegedExceptionAction<Object>) () -> null);
    }

    @Test
    void testMaybeReloginFromKeytabCallsCheck() throws Exception {
        HadoopConf conf = new HadoopConf("file:///");
        HadoopFileSystemProxy proxy = new HadoopFileSystemProxy(conf);

        UserGroupInformation ugi = Mockito.mock(UserGroupInformation.class);
        when(ugi.isFromKeytab()).thenReturn(true);

        set(proxy, "isAuthTypeKerberos", true);
        set(proxy, "userGroupInformation", ugi);

        // invoke private doAsPrivileged -> which should call maybeRelogin internally
        invoke(proxy, "doAsPrivileged");

        verify(ugi, times(1)).checkTGTAndReloginFromKeytab();
    }

    @Test
    void testMaybeReloginNotFromKeytabNoCheck() throws Exception {
        HadoopConf conf = new HadoopConf("file:///");
        HadoopFileSystemProxy proxy = new HadoopFileSystemProxy(conf);

        UserGroupInformation ugi = Mockito.mock(UserGroupInformation.class);
        when(ugi.isFromKeytab()).thenReturn(false);

        set(proxy, "isAuthTypeKerberos", true);
        set(proxy, "userGroupInformation", ugi);

        invoke(proxy, "doAsPrivileged");

        verify(ugi, never()).checkTGTAndReloginFromKeytab();
    }

    @Test
    void testMaybeReloginCheckThrowsSwallowed() throws Exception {
        HadoopConf conf = new HadoopConf("file:///");
        HadoopFileSystemProxy proxy = new HadoopFileSystemProxy(conf);

        UserGroupInformation ugi = Mockito.mock(UserGroupInformation.class);
        when(ugi.isFromKeytab()).thenReturn(true);
        doThrow(new IOException("test")).when(ugi).checkTGTAndReloginFromKeytab();

        set(proxy, "isAuthTypeKerberos", true);
        set(proxy, "userGroupInformation", ugi);

        // should not throw out
        Assertions.assertDoesNotThrow(
                () -> {
                    try {
                        invoke(proxy, "doAsPrivileged");
                    } catch (Exception e) {
                        // unwrap reflection InvocationTargetException if any
                        throw new RuntimeException(e);
                    }
                });

        verify(ugi, times(1)).checkTGTAndReloginFromKeytab();
    }

    @SuppressWarnings("unchecked")
    private static UserGroupInformation mockKeytabUgiExecutingActions() throws Exception {
        UserGroupInformation ugi = Mockito.mock(UserGroupInformation.class);
        when(ugi.isFromKeytab()).thenReturn(true);
        when(ugi.doAs(any(PrivilegedExceptionAction.class)))
                .thenAnswer(
                        invocation -> {
                            PrivilegedExceptionAction<Object> action = invocation.getArgument(0);
                            return action.run();
                        });
        return ugi;
    }

    @Test
    void testMaybeReloginHoldsUgiClassLockAndRestoresPriorKrb5Path(@TempDir Path tempDir)
            throws Exception {
        String krb5Key = "java.security.krb5.conf";
        String originalKrb5 = System.getProperty(krb5Key);
        String targetPath = tempDir.toUri().toString();
        try {
            // Case 1: prior krb5.conf is set; explicit proxy scopes override and restores it
            System.setProperty(krb5Key, "/tmp/default-cluster-krb5.conf");

            HadoopConf explicitConf = new HadoopConf("file:///");
            explicitConf.setKrb5Path("/tmp/target-cluster-krb5.conf");
            HadoopFileSystemProxy explicitProxy = new HadoopFileSystemProxy(explicitConf);

            UserGroupInformation explicitUgi = mockKeytabUgiExecutingActions();
            AtomicBoolean heldLock = new AtomicBoolean(false);
            AtomicReference<String> observedExplicitKrb5 = new AtomicReference<>();
            doAnswer(
                            invocation -> {
                                heldLock.set(Thread.holdsLock(UserGroupInformation.class));
                                observedExplicitKrb5.set(System.getProperty(krb5Key));
                                return null;
                            })
                    .when(explicitUgi)
                    .checkTGTAndReloginFromKeytab();

            set(explicitProxy, "isAuthTypeKerberos", true);
            set(explicitProxy, "userGroupInformation", explicitUgi);

            Assertions.assertTrue(explicitProxy.fileExist(targetPath));

            verify(explicitUgi, times(1)).checkTGTAndReloginFromKeytab();
            Assertions.assertTrue(
                    heldLock.get(),
                    "maybeRelogin must synchronize on UserGroupInformation.class while relogging");
            Assertions.assertEquals(
                    "/tmp/target-cluster-krb5.conf",
                    observedExplicitKrb5.get(),
                    "maybeRelogin must select the proxy's krb5.conf during relogin");
            Assertions.assertEquals(
                    "/tmp/default-cluster-krb5.conf",
                    System.getProperty(krb5Key),
                    "maybeRelogin must restore the prior java.security.krb5.conf after returning");

            // A subsequent default-configured proxy (no krb5Path) must observe the prior value
            HadoopConf defaultConf = new HadoopConf("file:///");
            HadoopFileSystemProxy defaultProxy = new HadoopFileSystemProxy(defaultConf);
            UserGroupInformation defaultUgi = mockKeytabUgiExecutingActions();
            AtomicReference<String> observedDefaultKrb5 = new AtomicReference<>();
            doAnswer(
                            invocation -> {
                                observedDefaultKrb5.set(System.getProperty(krb5Key));
                                return null;
                            })
                    .when(defaultUgi)
                    .checkTGTAndReloginFromKeytab();

            set(defaultProxy, "isAuthTypeKerberos", true);
            set(defaultProxy, "userGroupInformation", defaultUgi);

            Assertions.assertTrue(defaultProxy.fileExist(targetPath));
            Assertions.assertEquals(
                    "/tmp/default-cluster-krb5.conf",
                    observedDefaultKrb5.get(),
                    "default-configured proxy must not inherit another proxy's krb5Path");

            // Case 2: prior krb5.conf is unset (null); explicit proxy clears it after returning
            System.clearProperty(krb5Key);
            Assertions.assertTrue(explicitProxy.fileExist(targetPath));
            Assertions.assertNull(
                    System.getProperty(krb5Key),
                    "maybeRelogin must clear java.security.krb5.conf when it was previously unset");

            Assertions.assertTrue(defaultProxy.fileExist(targetPath));
            Assertions.assertNull(observedDefaultKrb5.get());
        } finally {
            if (originalKrb5 == null) {
                System.clearProperty(krb5Key);
            } else {
                System.setProperty(krb5Key, originalKrb5);
            }
        }
    }

    @Test
    void testMaybeReloginRestoresPriorKrb5PathOnFailure(@TempDir Path tempDir) throws Exception {
        String krb5Key = "java.security.krb5.conf";
        String originalKrb5 = System.getProperty(krb5Key);
        String targetPath = tempDir.toUri().toString();
        try {
            System.setProperty(krb5Key, "/tmp/default-cluster-krb5.conf");

            HadoopConf explicitConf = new HadoopConf("file:///");
            explicitConf.setKrb5Path("/tmp/target-cluster-krb5.conf");
            HadoopFileSystemProxy explicitProxy = new HadoopFileSystemProxy(explicitConf);

            UserGroupInformation explicitUgi = mockKeytabUgiExecutingActions();
            doThrow(new IOException("simulated relogin failure"))
                    .when(explicitUgi)
                    .checkTGTAndReloginFromKeytab();

            set(explicitProxy, "isAuthTypeKerberos", true);
            set(explicitProxy, "userGroupInformation", explicitUgi);

            Assertions.assertTrue(explicitProxy.fileExist(targetPath));
            verify(explicitUgi, times(1)).checkTGTAndReloginFromKeytab();
            Assertions.assertEquals(
                    "/tmp/default-cluster-krb5.conf",
                    System.getProperty(krb5Key),
                    "maybeRelogin must restore java.security.krb5.conf even when relogin throws");

            // Verify a default-configured proxy still observes the prior property after failure
            HadoopConf defaultConf = new HadoopConf("file:///");
            HadoopFileSystemProxy defaultProxy = new HadoopFileSystemProxy(defaultConf);
            UserGroupInformation defaultUgi = mockKeytabUgiExecutingActions();
            AtomicReference<String> observedDefaultKrb5 = new AtomicReference<>();
            doAnswer(
                            invocation -> {
                                observedDefaultKrb5.set(System.getProperty(krb5Key));
                                return null;
                            })
                    .when(defaultUgi)
                    .checkTGTAndReloginFromKeytab();

            set(defaultProxy, "isAuthTypeKerberos", true);
            set(defaultProxy, "userGroupInformation", defaultUgi);

            Assertions.assertTrue(defaultProxy.fileExist(targetPath));
            Assertions.assertEquals("/tmp/default-cluster-krb5.conf", observedDefaultKrb5.get());

            // Also verify unset property is cleared on failure
            System.clearProperty(krb5Key);
            Assertions.assertTrue(explicitProxy.fileExist(targetPath));
            Assertions.assertNull(System.getProperty(krb5Key));
        } finally {
            if (originalKrb5 == null) {
                System.clearProperty(krb5Key);
            } else {
                System.setProperty(krb5Key, originalKrb5);
            }
        }
    }

    @Test
    void testMaybeReloginBlocksWhileUgiClassLockIsHeld(@TempDir Path tempDir) throws Exception {
        String targetPath = tempDir.toUri().toString();
        HadoopConf conf = new HadoopConf("file:///");
        HadoopFileSystemProxy proxy = new HadoopFileSystemProxy(conf);

        UserGroupInformation ugi = mockKeytabUgiExecutingActions();
        CountDownLatch reachedMonitorEntry = new CountDownLatch(1);
        when(ugi.isFromKeytab())
                .thenAnswer(
                        invocation -> {
                            reachedMonitorEntry.countDown();
                            return true;
                        });

        CountDownLatch reloginEntered = new CountDownLatch(1);
        doAnswer(
                        invocation -> {
                            reloginEntered.countDown();
                            return null;
                        })
                .when(ugi)
                .checkTGTAndReloginFromKeytab();

        set(proxy, "isAuthTypeKerberos", true);
        set(proxy, "userGroupInformation", ugi);

        AtomicReference<Throwable> workerError = new AtomicReference<>();
        Thread worker =
                new Thread(
                        () -> {
                            try {
                                Assertions.assertTrue(proxy.fileExist(targetPath));
                            } catch (Throwable t) {
                                workerError.set(t);
                            }
                        });

        synchronized (UserGroupInformation.class) {
            worker.start();
            Assertions.assertTrue(
                    reachedMonitorEntry.await(5, TimeUnit.SECONDS),
                    "worker should reach maybeRelogin before monitor acquisition");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (worker.getState() != Thread.State.BLOCKED && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            Assertions.assertEquals(
                    Thread.State.BLOCKED,
                    worker.getState(),
                    "worker must block on UserGroupInformation.class while another thread holds it");
            Assertions.assertEquals(
                    1,
                    reloginEntered.getCount(),
                    "checkTGTAndReloginFromKeytab must not run while UserGroupInformation.class is held");
        }

        Assertions.assertTrue(
                reloginEntered.await(5, TimeUnit.SECONDS),
                "checkTGTAndReloginFromKeytab should proceed once UserGroupInformation.class is released");
        worker.join(5000);
        Assertions.assertNull(workerError.get());
        verify(ugi, times(1)).checkTGTAndReloginFromKeytab();
    }
}
