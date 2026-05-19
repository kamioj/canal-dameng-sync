package com.tddq.sync.sync.incremental;

import com.tddq.sync.database.connection.ConnectionManager;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.sql.Connection;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;

public class IncrementalSyncServiceConnectionReuseTest {

    @Test
    public void getOrCreateConnectionShouldReuseExistingValidConnection() throws Exception {
        IncrementalSyncService service = new IncrementalSyncService("test_table");
        Connection reusable = Mockito.mock(Connection.class);
        Mockito.when(reusable.isClosed()).thenReturn(false);
        Mockito.when(reusable.isValid(2)).thenReturn(true);

        setField(service, "reusableConnection", reusable);

        Connection first = invokeGetOrCreateConnection(service);
        Connection second = invokeGetOrCreateConnection(service);

        assertSame(reusable, first);
        assertSame(reusable, second);
        Mockito.verify(reusable, Mockito.never()).close();
    }

    @Test
    public void getOrCreateConnectionShouldRecreateWhenConnectionInvalid() throws Exception {
        IncrementalSyncService service = new IncrementalSyncService("test_table");
        Connection invalid = Mockito.mock(Connection.class);
        Mockito.when(invalid.isClosed()).thenReturn(false);
        Mockito.when(invalid.isValid(2)).thenReturn(false);

        Connection replacement = Mockito.mock(Connection.class);
        Mockito.when(replacement.isClosed()).thenReturn(false);
        Mockito.when(replacement.isValid(2)).thenReturn(true);

        setField(service, "reusableConnection", invalid);

        try (MockedStatic<ConnectionManager> mocked = Mockito.mockStatic(ConnectionManager.class)) {
            mocked.when(ConnectionManager::getDamengConnection).thenReturn(replacement);

            Connection actual = invokeGetOrCreateConnection(service);

            assertSame(replacement, actual);
            Mockito.verify(invalid).close();
            mocked.verify(ConnectionManager::getDamengConnection, Mockito.times(1));
        }
    }

    @Test
    public void stopShouldCloseReusableConnectionAndClearState() throws Exception {
        IncrementalSyncService service = new IncrementalSyncService("test_table");
        Connection reusable = Mockito.mock(Connection.class);
        setField(service, "reusableConnection", reusable);
        setField(service, "running", true);

        service.stop();

        Mockito.verify(reusable, Mockito.times(1)).close();
        assertNull(getField(service, "reusableConnection"));
        assertFalse((Boolean) getField(service, "running"));
    }

    private static Connection invokeGetOrCreateConnection(IncrementalSyncService service) throws Exception {
        Method method = IncrementalSyncService.class.getDeclaredMethod("getOrCreateConnection");
        method.setAccessible(true);
        return (Connection) method.invoke(service);
    }

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static Object getField(Object target, String fieldName) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.get(target);
    }
}
