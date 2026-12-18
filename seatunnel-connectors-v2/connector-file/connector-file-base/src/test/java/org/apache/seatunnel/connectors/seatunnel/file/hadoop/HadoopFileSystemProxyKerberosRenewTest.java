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
import org.mockito.Mockito;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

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

    @Test
    void testMaybeReloginHoldsUgiClassLockAndRestoresKrb5Path() throws Exception {
        String krb5Key = "java.security.krb5.conf";
        String originalKrb5 = System.getProperty(krb5Key);
        try {
            System.setProperty(krb5Key, "/tmp/other-cluster-krb5.conf");

            HadoopConf conf = new HadoopConf("file:///");
            conf.setKrb5Path("/tmp/target-cluster-krb5.conf");
            HadoopFileSystemProxy proxy = new HadoopFileSystemProxy(conf);

            UserGroupInformation ugi = Mockito.mock(UserGroupInformation.class);
            when(ugi.isFromKeytab()).thenReturn(true);

            AtomicBoolean heldLock = new AtomicBoolean(false);
            AtomicReference<String> observedKrb5 = new AtomicReference<>();
            doAnswer(
                            invocation -> {
                                heldLock.set(Thread.holdsLock(UserGroupInformation.class));
                                observedKrb5.set(System.getProperty(krb5Key));
                                return null;
                            })
                    .when(ugi)
                    .checkTGTAndReloginFromKeytab();

            set(proxy, "isAuthTypeKerberos", true);
            set(proxy, "userGroupInformation", ugi);

            invoke(proxy, "doAsPrivileged");

            verify(ugi, times(1)).checkTGTAndReloginFromKeytab();
            Assertions.assertTrue(
                    heldLock.get(),
                    "maybeRelogin must synchronize on UserGroupInformation.class while relogging");
            Assertions.assertEquals(
                    "/tmp/target-cluster-krb5.conf",
                    observedKrb5.get(),
                    "maybeRelogin must restore the proxy's krb5.conf before relogging");
        } finally {
            if (originalKrb5 == null) {
                System.clearProperty(krb5Key);
            } else {
                System.setProperty(krb5Key, originalKrb5);
            }
        }
    }

    @Test
    void testMaybeReloginBlocksWhileUgiClassLockIsHeld() throws Exception {
        HadoopConf conf = new HadoopConf("file:///");
        HadoopFileSystemProxy proxy = new HadoopFileSystemProxy(conf);

        UserGroupInformation ugi = Mockito.mock(UserGroupInformation.class);
        when(ugi.isFromKeytab()).thenReturn(true);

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

        CountDownLatch workerStarted = new CountDownLatch(1);
        AtomicReference<Throwable> workerError = new AtomicReference<>();
        Thread worker =
                new Thread(
                        () -> {
                            workerStarted.countDown();
                            try {
                                invoke(proxy, "doAsPrivileged");
                            } catch (Throwable t) {
                                workerError.set(t);
                            }
                        });

        synchronized (UserGroupInformation.class) {
            worker.start();
            Assertions.assertTrue(workerStarted.await(5, TimeUnit.SECONDS));
            Assertions.assertFalse(
                    reloginEntered.await(150, TimeUnit.MILLISECONDS),
                    "checkTGTAndReloginFromKeytab must not run while another thread holds UserGroupInformation.class");
        }

        Assertions.assertTrue(
                reloginEntered.await(5, TimeUnit.SECONDS),
                "checkTGTAndReloginFromKeytab should proceed once UserGroupInformation.class is released");
        worker.join(5000);
        Assertions.assertNull(workerError.get());
        verify(ugi, times(1)).checkTGTAndReloginFromKeytab();
    }
}
