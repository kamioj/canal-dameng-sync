package com.tddq.sync.database.dameng;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.sql.Connection;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;

public class PrimaryKeyCachePropertyTest {

    private final PrimaryKeyCache cache = PrimaryKeyCache.getInstance();

    @Before
    public void setUp() {
        cache.invalidateAll();
    }

    @After
    public void tearDown() {
        cache.invalidateAll();
    }

    @Test
    public void propertyPrimaryKeyCacheHitShouldOnlyQueryOncePerTable() throws Exception {
        Connection conn = Mockito.mock(Connection.class);
        try (MockedStatic<DamengTableOperator> mocked = Mockito.mockStatic(DamengTableOperator.class)) {
            for (int i = 0; i < 50; i++) {
                String tableLower = "t_cache_hit_" + i;
                String tableUpper = tableLower.toUpperCase();
                List<String> expected = Arrays.asList("ID_" + i);
                mocked.when(() -> DamengTableOperator.getPrimaryKeys(conn, tableLower)).thenReturn(expected);

                List<String> first = cache.getPrimaryKeys(conn, tableLower);
                List<String> second = cache.getPrimaryKeys(conn, tableUpper);

                assertEquals(expected, first);
                assertSame(first, second);
                mocked.verify(() -> DamengTableOperator.getPrimaryKeys(conn, tableLower), Mockito.times(1));
            }
        }
    }

    @Test
    public void propertyPrimaryKeyCacheInvalidationShouldOnlyEvictTargetEntries() throws Exception {
        Connection conn = Mockito.mock(Connection.class);
        String tableA = "t_cache_a";
        String tableB = "t_cache_b";
        List<String> pksA = Arrays.asList("A_ID");
        List<String> pksB = Arrays.asList("B_ID");

        try (MockedStatic<DamengTableOperator> mocked = Mockito.mockStatic(DamengTableOperator.class)) {
            mocked.when(() -> DamengTableOperator.getPrimaryKeys(conn, tableA)).thenReturn(pksA);
            mocked.when(() -> DamengTableOperator.getPrimaryKeys(conn, tableB)).thenReturn(pksB);

            cache.getPrimaryKeys(conn, tableA);
            cache.getPrimaryKeys(conn, tableB);

            cache.invalidate(tableA.toUpperCase());
            cache.getPrimaryKeys(conn, tableA);
            cache.getPrimaryKeys(conn, tableB);

            mocked.verify(() -> DamengTableOperator.getPrimaryKeys(conn, tableA), Mockito.times(2));
            mocked.verify(() -> DamengTableOperator.getPrimaryKeys(conn, tableB), Mockito.times(1));

            cache.invalidateAll();
            cache.getPrimaryKeys(conn, tableA);
            cache.getPrimaryKeys(conn, tableB);

            mocked.verify(() -> DamengTableOperator.getPrimaryKeys(conn, tableA), Mockito.times(3));
            mocked.verify(() -> DamengTableOperator.getPrimaryKeys(conn, tableB), Mockito.times(2));
        }
    }
}
