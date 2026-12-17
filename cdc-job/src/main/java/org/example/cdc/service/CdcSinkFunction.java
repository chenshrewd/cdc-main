package org.example.cdc.service;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.example.cdc.model.CdcEvent;

import java.io.Serial;
import java.sql.*;
import java.util.*;
import java.util.stream.Collectors;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.service
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:34:21
 * @Description: TODO
 * @Version: 1.0
 **/
@Slf4j
public class CdcSinkFunction extends RichSinkFunction<CdcEvent> {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     ◦ 数据库 driver class name

     */
    private static final String DRIVER_CLASS_NAME = "com.mysql.cj.jdbc.Driver";

    /**
     ◦ 数据库连接超时时间

     */
    private static final int CONNECTION_TIMEOUT = 5;

    /**
     ◦ _cdc_origin 列的同步值，用于防环回

     **/
    private static final String CDC_ORIGIN_VALUE = "cdc_sync";

    /**
     ◦ _cdc_origin 列的名称，用于防环回

     */
    private static final String CDC_ORIGIN_COLUMN = "_cdc_origin";

    /**
     ◦ sink db url

     */
    private final String jdbcUrl;

    /**
     ◦ sink db 用户名

     */
    private final String username;

    /**
     ◦ sink db 密码

     */
    private final String password;

    /**
     ◦ 同步表映射: "sourceDb.table" → "sinkDb.table"

     */
    private final Map<String, String> tableMapping;

    /**
     ◦ 目标数据库名，用于正则模式匹配表的动态映射回退

     */
    private final String sinkDatabase;

    private transient Connection connection;

    /**
     ◦ 主键缓存

     */
    private transient Map<String, List<String>> primaryKeyCache;

    /**
     ◦ _cdc_origin 缓存

     */
    private transient Map<String, Boolean> cdcOriginColumnCache;

    public CdcSinkFunction(String jdbcUrl, String username, String password,
                           Map<String, String> tableMapping, String sinkDatabase) {
        this.jdbcUrl = jdbcUrl;
        this.username = username;
        this.password = password;
        this.tableMapping = tableMapping;
        this.sinkDatabase = sinkDatabase;
    }

    /**
     ◦ Flink 初始化方法，建立数据库连接并预加载元数据

     */
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        try {
            Class.forName(DRIVER_CLASS_NAME);
        } catch (ClassNotFoundException e) {
            throw new RuntimeException("database driver not found in classpath", e);
        }
        // 建立 数据库连接
        connection = DriverManager.getConnection(jdbcUrl, username, password);
        connection.setAutoCommit(true);

        primaryKeyCache = new HashMap<>();
        cdcOriginColumnCache = new HashMap<>();

        // 设置 session 变量，标识当前连接是 CDC 复制连接
        // 触发器会检查此变量，CDC 连接的写入允许设置 _cdc_origin
        try (Statement stmt = connection.createStatement()) {
            stmt.execute("SET @_cdc_replicating = 1");
            log.info("Set session variable @_cdc_replicating = 1");
        }

        // 预加载所有目标表的主键信息和 _cdc_origin 列存在性
        for (String sinkFullTable : tableMapping.values()) {
            // 分割.获取数据库名与表名，如 config.tenant ==> [config, tenant]
            String[] parts = sinkFullTable.split("\\.", 2);
            // 查询主键列
            List<String> pks = queryPrimaryKeys(parts[0], parts[1]);
            primaryKeyCache.put(sinkFullTable, pks);
            // 判断 _cdc_origin 列是否存在
            boolean hasCdcOrigin = hasColumn(parts[0], parts[1], CDC_ORIGIN_COLUMN);
            cdcOriginColumnCache.put(sinkFullTable, hasCdcOrigin);
            log.info("Loaded {} PK: {}, hasCdcOrigin: {}", sinkFullTable, pks, hasCdcOrigin);
        }
    }

    /**
     ◦ 核心处理方法，处理每个接收到的 CDC 事件

     */
    @Override
    public void invoke(CdcEvent event, Context context) throws Exception {
        // 拼接 数据库名.表名
        String sourceKey = event.getDatabase() + "." + event.getTable();
        // 查询目标表名
        String sinkFullTable = tableMapping.get(sourceKey);
        // 正则模式回退: 使用 sinkDatabase + 原表名
        if (sinkFullTable == null && sinkDatabase != null) {
            sinkFullTable = sinkDatabase + "." + event.getTable();
        }
        if (sinkFullTable == null) {
            // 不在映射中的表，跳过
            return;
        }

        String[] parts = sinkFullTable.split("\\.", 2);
        String sinkDb = parts[0];
        String sinkTable = parts[1];

        // 懒加载: 为动态发现的表加载主键和列信息（缓存）
        if (!primaryKeyCache.containsKey(sinkFullTable)) {
            List<String> pks = queryPrimaryKeys(sinkDb, sinkTable);
            primaryKeyCache.put(sinkFullTable, pks);
            boolean hasCdcOrigin = hasColumn(sinkDb, sinkTable, CDC_ORIGIN_COLUMN);
            cdcOriginColumnCache.put(sinkFullTable, hasCdcOrigin);
            log.info("Lazy-loaded {} PK: {} hasCdcOrigin: {}", sinkFullTable, pks, hasCdcOrigin);
        }

        List<String> primaryKeys = primaryKeyCache.getOrDefault(sinkFullTable, Collections.emptyList());
        boolean hasCdcOrigin = cdcOriginColumnCache.getOrDefault(sinkFullTable, false);

        try {
            switch (event.getOp()) {
                // INSERT
                case "c":
                    // SNAPSHOT READ
                case "r":
                    // UPDATE
                case "u":
                    Map<String, Object> afterData = new LinkedHashMap<>(event.getAfter());
                    // 注入 _cdc_origin 标记，用于防环回
                    if (hasCdcOrigin) {
                        afterData.put(CDC_ORIGIN_COLUMN, CDC_ORIGIN_VALUE);
                    }
                    upsert(sinkDb, sinkTable, afterData, primaryKeys);
                    break;
                // DELETE
                case "d":
                    delete(sinkDb, sinkTable, event.getBefore(), primaryKeys);
                    break;
                default:
                    log.error("Unknown op: {}", event.getOp());
            }
        } catch (SQLException e) {
            // 连接断开时尝试重连
            if (!connection.isValid(CONNECTION_TIMEOUT)) {
                log.info("Reconnecting to sink database... Url is {} ", jdbcUrl);
                connection = DriverManager.getConnection(jdbcUrl, username, password);
                connection.setAutoCommit(true);
                // 重连后重新设置 session 变量
                try (Statement stmt = connection.createStatement()) {
                    stmt.execute("SET @_cdc_replicating = 1");
                }
                // 重试
                invoke(event, context);
            } else {
                throw e;
            }
        }
    }

    /**
     ◦ UPSERT: INSERT ... ON DUPLICATE KEY UPDATE

     */
    private void upsert(String db, String table, Map<String, Object> data,
                        List<String> primaryKeys) throws SQLException {
        if (data == null || data.isEmpty()) {
            return;
        }

        // 拼接 sql 语句
        List<String> columns = new ArrayList<>(data.keySet());
        String colList = columns.stream()
                .map(c -> "`" + c + "`")
                .collect(Collectors.joining(", "));
        String placeholders = columns.stream()
                .map(c -> "?")
                .collect(Collectors.joining(", "));
        String updateClause = columns.stream()
                .filter(c -> !primaryKeys.contains(c))
                .map(c -> "`" + c + "` = VALUES(`" + c + "`)")
                .collect(Collectors.joining(", "));

        String sql;
        if (updateClause.isEmpty()) {
            // 只有主键列，无需更新
            sql = String.format("INSERT IGNORE INTO `%s`.`%s` (%s) VALUES (%s)",
                    db, table, colList, placeholders);
        } else {
            // INSERT ... ON DUPLICATE KEY UPDATE 语法，如果主键无冲突会插入，有冲突则更新
            sql = String.format("INSERT INTO `%s`.`%s` (%s) VALUES (%s) ON DUPLICATE KEY UPDATE %s",
                    db, table, colList, placeholders, updateClause);
        }

        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            for (int i = 0; i < columns.size(); i++) {
                ps.setObject(i + 1, data.get(columns.get(i)));
            }
            ps.executeUpdate();
        }
    }

    /**
     ◦ DELETE BY PRIMARY KEY

     */
    private void delete(String db, String table, Map<String, Object> data,
                        List<String> primaryKeys) throws SQLException {
        if (data == null || primaryKeys.isEmpty()) {
            return;
        }

        // 拼接 sql 语句
        String whereClause = primaryKeys.stream()
                .map(pk -> "`" + pk + "` = ?")
                .collect(Collectors.joining(" AND "));

        String sql = String.format("DELETE FROM `%s`.`%s` WHERE %s", db, table, whereClause);

        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            for (int i = 0; i < primaryKeys.size(); i++) {
                ps.setObject(i + 1, data.get(primaryKeys.get(i)));
            }
            ps.executeUpdate();
        }
    }

    /**
     ◦ 从 information_schema 查询目标表的主键列

     */
    private List<String> queryPrimaryKeys(String database, String table) throws SQLException {
        List<String> pks = new ArrayList<>();
        String sql = "SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE " +
                "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND CONSTRAINT_NAME = 'PRIMARY' " +
                "ORDER BY ORDINAL_POSITION";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, database);
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    pks.add(rs.getString("COLUMN_NAME"));
                }
            }
        }
        return pks;
    }

    /**
     ◦ 检查目标表是否包含指定列（用于检测 _cdc_origin 列是否存在）

     */
    private boolean hasColumn(String database, String table, String column) throws SQLException {
        String sql = "SELECT COUNT(*) FROM information_schema.COLUMNS " +
                "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?";
        try (PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setString(1, database);
            ps.setString(2, table);
            ps.setString(3, column);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getInt(1) > 0;
            }
        }
    }

    @Override
    public void close() throws Exception {
        if (connection != null && !connection.isClosed()) {
            connection.close();
        }
        super.close();
    }
}