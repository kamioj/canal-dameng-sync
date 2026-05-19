package com.tddq.sync.database.dameng;

import org.junit.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.fail;

public class DamengUtilBatchMergeTest {

    @Test
    public void batchMergeShouldUseBatchExecutionForNormalRows() throws Exception {
        Connection conn = Mockito.mock(Connection.class);
        PreparedStatement stmt = Mockito.mock(PreparedStatement.class);
        Mockito.when(conn.prepareStatement(ArgumentMatchers.anyString())).thenReturn(stmt);
        Mockito.when(stmt.executeBatch()).thenReturn(new int[]{1, 1});

        List<String> columns = Arrays.asList("id", "name");
        List<String> primaryKeys = Arrays.asList("id");
        List<List<Object>> rows = Arrays.<List<Object>>asList(
            Arrays.<Object>asList(1, "A"),
            Arrays.<Object>asList(2, "B")
        );

        DamengUtil.batchMerge(conn, "t_user", columns, rows, primaryKeys);

        Mockito.verify(stmt, Mockito.times(2)).addBatch();
        Mockito.verify(stmt, Mockito.times(1)).executeBatch();
        Mockito.verify(stmt, Mockito.never()).executeUpdate();
        Mockito.verify(conn, Mockito.atLeastOnce()).commit();
        Mockito.verify(conn, Mockito.times(1)).setAutoCommit(false);
        Mockito.verify(conn, Mockito.times(1)).setAutoCommit(true);
    }

    @Test
    public void batchMergeShouldRollbackAndThrowForNonConstraintError() throws Exception {
        Connection conn = Mockito.mock(Connection.class);
        PreparedStatement stmt = Mockito.mock(PreparedStatement.class);
        Mockito.when(conn.prepareStatement(ArgumentMatchers.anyString())).thenReturn(stmt);
        Mockito.when(stmt.executeBatch()).thenThrow(new SQLException("syntax error"));

        List<String> columns = Arrays.asList("id", "name");
        List<String> primaryKeys = Arrays.asList("id");
        List<List<Object>> rows = Arrays.<List<Object>>asList(
            Arrays.<Object>asList(1, "A")
        );

        try {
            DamengUtil.batchMerge(conn, "t_user", columns, rows, primaryKeys);
            fail("expected SQLException");
        } catch (SQLException expected) {
            Mockito.verify(conn, Mockito.atLeastOnce()).rollback();
            Mockito.verify(conn, Mockito.times(1)).setAutoCommit(true);
        }
    }

    @Test
    public void batchMergeShouldFallbackToRowByRowWhenReferentialConstraintFails() throws Exception {
        Connection conn = Mockito.mock(Connection.class);
        PreparedStatement stmt = Mockito.mock(PreparedStatement.class);
        Mockito.when(conn.prepareStatement(ArgumentMatchers.anyString())).thenReturn(stmt);
        Mockito.when(stmt.executeBatch()).thenThrow(new SQLException("违反引用约束[CONS_001]"));
        Mockito.when(stmt.executeUpdate())
            .thenReturn(1)
            .thenThrow(new SQLException("违反引用约束[CONS_001]"))
            .thenReturn(1);

        List<String> columns = Arrays.asList("id", "parent_id", "name");
        List<String> primaryKeys = Arrays.asList("id");
        List<List<Object>> rows = Arrays.<List<Object>>asList(
            Arrays.<Object>asList(1, 10, "A"),
            Arrays.<Object>asList(2, 11, "B")
        );

        DamengUtil.batchMerge(conn, "t_child", columns, rows, primaryKeys);

        Mockito.verify(stmt, Mockito.times(2)).addBatch();
        Mockito.verify(stmt, Mockito.times(1)).executeBatch();
        Mockito.verify(stmt, Mockito.times(3)).executeUpdate();
        Mockito.verify(conn, Mockito.atLeastOnce()).rollback();
        Mockito.verify(conn, Mockito.atLeast(2)).commit();
        Mockito.verify(conn, Mockito.times(1)).setAutoCommit(true);
    }
}
