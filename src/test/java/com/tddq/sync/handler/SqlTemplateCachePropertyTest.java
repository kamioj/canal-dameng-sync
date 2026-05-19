package com.tddq.sync.handler;

import com.alibaba.otter.canal.protocol.CanalEntry;
import com.tddq.sync.handler.delete.DeleteSqlBuilder;
import com.tddq.sync.handler.insert.InsertSqlBuilder;
import com.tddq.sync.handler.update.UpdateSqlBuilder;
import org.junit.After;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class SqlTemplateCachePropertyTest {

    @After
    public void cleanup() {
        InsertSqlBuilder.invalidateAll();
        UpdateSqlBuilder.invalidateAll();
        DeleteSqlBuilder.invalidateAll();
    }

    @Test
    public void propertyInsertSqlTemplateCacheIdempotence() {
        InsertSqlBuilder builder = new InsertSqlBuilder();
        Random random = new Random(20260221L);

        for (int i = 0; i < 100; i++) {
            String tableName = "t_insert_" + i;
            List<CanalEntry.Column> columns = randomColumns(random, 1 + random.nextInt(6));

            String sql1 = builder.build(tableName, columns);
            String sql2 = builder.build(tableName, columns);

            assertEquals(sql1, sql2);
            assertEquals(columns.size(), count(sql1, '?'));
        }
    }

    @Test
    public void propertyUpdateSqlTemplateCacheIdempotence() {
        UpdateSqlBuilder builder = new UpdateSqlBuilder();
        Random random = new Random(20260222L);

        for (int i = 0; i < 100; i++) {
            String tableName = "t_update_" + i;
            int colSize = 2 + random.nextInt(5);
            List<CanalEntry.Column> columns = randomColumns(random, colSize);
            List<String> primaryKeys = new ArrayList<>();
            primaryKeys.add(columns.get(0).getName());
            if (colSize > 2 && random.nextBoolean()) {
                primaryKeys.add(columns.get(1).getName());
            }

            String sql1 = builder.build(tableName, columns, primaryKeys);
            String sql2 = builder.build(tableName, columns, primaryKeys);
            assertEquals(sql1, sql2);

            String upper = sql1.toUpperCase();
            int whereIdx = upper.indexOf(" WHERE ");
            String setPart = whereIdx > 0 ? upper.substring(0, whereIdx) : upper;
            String wherePart = whereIdx > 0 ? upper.substring(whereIdx) : "";

            for (String pk : primaryKeys) {
                String quotedPk = "\"" + pk.toUpperCase() + "\" = ?";
                assertFalse(setPart.contains(quotedPk));
                assertTrue(wherePart.contains(quotedPk));
            }
        }
    }

    @Test
    public void propertyDeleteSqlTemplateCacheIdempotence() {
        DeleteSqlBuilder builder = new DeleteSqlBuilder();
        Random random = new Random(20260223L);

        for (int i = 0; i < 100; i++) {
            String tableName = "t_delete_" + i;
            List<String> primaryKeys = new ArrayList<>();
            primaryKeys.add("ID");
            if (random.nextBoolean()) {
                primaryKeys.add("TENANT_ID");
            }

            String where1 = builder.buildWhereClause(primaryKeys);
            String where2 = builder.buildWhereClause(primaryKeys);
            String sql1 = builder.buildDeleteSql(tableName, primaryKeys);
            String sql2 = builder.buildDeleteSql(tableName, primaryKeys);

            assertEquals(where1, where2);
            assertEquals(sql1, sql2);
            for (String pk : primaryKeys) {
                assertTrue(sql1.contains("\"" + pk + "\" = ?"));
            }
        }
    }

    private static List<CanalEntry.Column> randomColumns(Random random, int size) {
        List<CanalEntry.Column> columns = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            String name = "c_" + i + "_" + random.nextInt(1000);
            columns.add(CanalEntry.Column.newBuilder().setName(name).build());
        }
        return columns;
    }

    private static int count(String value, char target) {
        int c = 0;
        for (int i = 0; i < value.length(); i++) {
            if (value.charAt(i) == target) {
                c++;
            }
        }
        return c;
    }
}
