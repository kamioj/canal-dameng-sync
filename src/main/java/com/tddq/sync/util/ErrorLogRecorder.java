package com.tddq.sync.util;

import com.alibaba.otter.canal.protocol.CanalEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;
import java.text.SimpleDateFormat;
import java.util.Date;

/**
 * 错误日志记录器
 * 用于记录处理失败的消息详细信息，便于人工修复
 */
public class ErrorLogRecorder {
    private static final Logger logger = LoggerFactory.getLogger(ErrorLogRecorder.class);
    private static final String ERROR_LOG_DIR = "./error-logs";
    private static final SimpleDateFormat DATE_FORMAT = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss.SSS");
    private static final SimpleDateFormat FILE_DATE_FORMAT = new SimpleDateFormat("yyyy-MM-dd");

    /**
     * 记录处理失败的消息详细信息
     */
    public static void recordError(String tableName, CanalEntry.Entry entry, Exception error) {
        File logDir = new File(ERROR_LOG_DIR);
        if (!logDir.exists()) {
            boolean created = logDir.mkdirs();
            if (!created) {
                logger.warn("创建错误日志目录失败: {}", ERROR_LOG_DIR);
            }
        }

        String fileName = String.format("%s/%s-error-%s.log", 
                ERROR_LOG_DIR, tableName, FILE_DATE_FORMAT.format(new Date()));
        
        try (PrintWriter writer = new PrintWriter(new FileWriter(fileName, true))) {
            // Java 8 兼容：手动生成分隔线
            StringBuilder separator = new StringBuilder();
            for (int i = 0; i < 80; i++) {
                separator.append("=");
            }
            writer.println(separator.toString());
            writer.println("错误时间: " + DATE_FORMAT.format(new Date()));
            writer.println("表名: " + tableName);
            
            if (entry != null && entry.hasHeader()) {
                CanalEntry.Header header = entry.getHeader();
                writer.println("Binlog文件: " + header.getLogfileName());
                writer.println("Binlog位置: " + header.getLogfileOffset());
                writer.println("执行时间: " + new Date(header.getExecuteTime()));
                writer.println("事件类型: " + header.getEventType());
                writer.println("Schema: " + header.getSchemaName());
                writer.println("表名(Header): " + header.getTableName());
            }
            
            if (entry != null && entry.getEntryType() == CanalEntry.EntryType.ROWDATA) {
                try {
                    CanalEntry.RowChange rowChange = CanalEntry.RowChange.parseFrom(entry.getStoreValue());
                    writer.println("事件类型(RowChange): " + rowChange.getEventType());
                    writer.println("是否DDL: " + rowChange.getIsDdl());
                    
                    if (rowChange.getRowDatasCount() > 0) {
                        writer.println("数据行数: " + rowChange.getRowDatasCount());
                        writer.println("数据内容:");
                        for (int i = 0; i < Math.min(rowChange.getRowDatasCount(), 5); i++) {
                            CanalEntry.RowData rowData = rowChange.getRowDatas(i);
                            writer.println("  行 " + (i + 1) + ":");
                            if (rowData.getBeforeColumnsCount() > 0) {
                                writer.println("    变更前:");
                                for (CanalEntry.Column col : rowData.getBeforeColumnsList()) {
                                    writer.println("      " + col.getName() + " = " + col.getValue() + 
                                            " (updated=" + col.getUpdated() + ")");
                                }
                            }
                            if (rowData.getAfterColumnsCount() > 0) {
                                writer.println("    变更后:");
                                for (CanalEntry.Column col : rowData.getAfterColumnsList()) {
                                    writer.println("      " + col.getName() + " = " + col.getValue() + 
                                            " (updated=" + col.getUpdated() + ")");
                                }
                            }
                        }
                        if (rowChange.getRowDatasCount() > 5) {
                            writer.println("  ... (还有 " + (rowChange.getRowDatasCount() - 5) + " 行数据)");
                        }
                    }
                } catch (Exception e) {
                    writer.println("解析RowChange失败: " + e.getMessage());
                }
            }
            
            writer.println("错误信息: " + error.getMessage());
            writer.println("错误堆栈:");
            error.printStackTrace(writer);
            writer.println();
            writer.flush();
            
        } catch (IOException e) {
            logger.error("写入错误日志失败: " + fileName, e);
        }
    }

    /**
     * 记录处理失败的消息（简化版，仅记录关键信息）
     */
    public static void recordErrorSimple(String tableName, String binlogFile, Long binlogPosition, 
                                         String eventType, Exception error) {
        File logDir = new File(ERROR_LOG_DIR);
        if (!logDir.exists()) {
            logDir.mkdirs();
        }

        String fileName = String.format("%s/%s-error-%s.log", 
                ERROR_LOG_DIR, tableName, FILE_DATE_FORMAT.format(new Date()));
        
        try (PrintWriter writer = new PrintWriter(new FileWriter(fileName, true))) {
            writer.println(String.format("[%s] 表=%s, Binlog=%s:%d, 事件=%s, 错误=%s",
                    DATE_FORMAT.format(new Date()), tableName, binlogFile, binlogPosition, 
                    eventType, error.getMessage()));
            writer.flush();
        } catch (IOException e) {
            logger.error("写入错误日志失败: " + fileName, e);
        }
    }
}

