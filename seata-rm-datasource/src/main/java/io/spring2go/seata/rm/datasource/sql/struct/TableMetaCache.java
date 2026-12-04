package io.spring2go.seata.rm.datasource.sql.struct;

import com.alibaba.druid.pool.DruidDataSource;
import com.alibaba.druid.util.StringUtils;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import io.spring2go.seata.common.exception.ShouldNeverHappenException;
import io.spring2go.seata.core.context.RootContext;
import io.spring2go.seata.rm.datasource.DataSourceProxy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Created by william on May, 2020
 */
public class TableMetaCache {
    private static final Logger LOGGER = LoggerFactory.getLogger(TableMetaCache.class);
    private static final long CACHE_SIZE = 100000;

    private static final long EXPIRE_TIME = 900 * 1000;

    private static final Cache<String, TableMeta> TABLE_META_CACHE = CacheBuilder.newBuilder().maximumSize(CACHE_SIZE)
            .expireAfterWrite(EXPIRE_TIME, TimeUnit.MILLISECONDS).softValues().build();

    public static TableMeta getTableMeta(DataSourceProxy dataSourceProxy, String tableName) {
        return getTableMeta(dataSourceProxy.getTargetDataSource(), tableName);
    }

    public static TableMeta getTableMeta(final DruidDataSource druidDataSource, final String tableName) {
        if (StringUtils.isEmpty(tableName)) {
            throw new IllegalArgumentException("TableMeta cannot be fetched without tableName");
        }

        String dataSourceKey = druidDataSource.getUrl();

        TableMeta tmeta = null;
        Throwable lastEx = null;
        final String key = dataSourceKey + "." + tableName;
        try {
            tmeta = TABLE_META_CACHE.get(key, new Callable<TableMeta>() {
                @Override
                public TableMeta call() throws Exception {
                    return fetchSchema(druidDataSource, tableName);
                }
            });
        } catch (ExecutionException e) {
            lastEx = e.getCause() != null ? e.getCause() : e;
            LOGGER.warn("Failed to load table meta from cache for table [{}]", tableName, lastEx);
        }

        if (tmeta == null) {
            try {
                tmeta = fetchSchema(druidDataSource, tableName);
            } catch (SQLException e) {
                lastEx = e;
                LOGGER.warn("Failed to fetch table meta directly for table [{}]", tableName, e);
            }
        }

        if (tmeta == null) {
            throw new ShouldNeverHappenException(
                    String.format("[xid:%s]get tablemeta failed for table %s", RootContext.getXID(), tableName),
                    lastEx);
        }
        return tmeta;
    }

    private static TableMeta fetchSchema(DruidDataSource druidDataSource, String tableName) throws SQLException {
        return fetchSchemeInDefaultWay(druidDataSource, tableName);
    }

    private static TableMeta fetchSchemeInDefaultWay(DruidDataSource druidDataSource, String tableName) throws SQLException {
        Connection conn = null;
        java.sql.Statement stmt = null;
        java.sql.ResultSet rs = null;
        try {
            conn = druidDataSource.getConnection();
            stmt = conn.createStatement();
            StringBuffer sb = new StringBuffer("SELECT * FROM " + tableName + " LIMIT 1");
            rs = stmt.executeQuery(sb.toString());
            ResultSetMetaData rsmd = rs.getMetaData();
            DatabaseMetaData dbmd = conn.getMetaData();

            return resultSetMetaToSchema(rsmd, dbmd);
        } catch (Exception e) {
            if (e instanceof SQLException) {
                throw ((SQLException) e);
            }
            throw new SQLException("Failed to fetch schema of " + tableName, e);

        } finally {
            if (rs != null) {
                rs.close();
            }
            if (stmt != null) {
                stmt.close();
            }
            if (conn != null) {
                conn.close();
            }
        }
    }

    private static TableMeta resultSetMetaToSchema(ResultSetMetaData rsmd, DatabaseMetaData dbmd) throws SQLException {
        String tableName = rsmd.getTableName(1);
        String schemaName = rsmd.getSchemaName(1);
        String catalogName = rsmd.getCatalogName(1);

        TableMeta tm = new TableMeta();
        tm.setTableName(tableName);

        try (ResultSet rs1 = dbmd.getColumns(catalogName, schemaName, tableName, "%")) {
            while (rs1.next()) {
                ColumnMeta col = new ColumnMeta();
                col.setTableCat(rs1.getString("TABLE_CAT"));
                col.setTableSchemaName(rs1.getString("TABLE_SCHEM"));
                col.setTableName(rs1.getString("TABLE_NAME"));
                col.setColumnName(rs1.getString("COLUMN_NAME").toUpperCase());
                col.setDataType(rs1.getInt("DATA_TYPE"));
                col.setDataTypeName(rs1.getString("TYPE_NAME"));
                col.setColumnSize(rs1.getInt("COLUMN_SIZE"));
                col.setDecimalDigits(rs1.getInt("DECIMAL_DIGITS"));
                col.setNumPrecRadix(rs1.getInt("NUM_PREC_RADIX"));
                col.setNullAble(rs1.getInt("NULLABLE"));
                col.setRemarks(rs1.getString("REMARKS"));
                col.setColumnDef(rs1.getString("COLUMN_DEF"));
                col.setSqlDataType(rs1.getInt("SQL_DATA_TYPE"));
                col.setSqlDatetimeSub(rs1.getInt("SQL_DATETIME_SUB"));
                col.setCharOctetLength(rs1.getInt("CHAR_OCTET_LENGTH"));
                col.setOrdinalPosition(rs1.getInt("ORDINAL_POSITION"));
                col.setIsNullAble(rs1.getString("IS_NULLABLE"));
                col.setIsAutoincrement(rs1.getString("IS_AUTOINCREMENT"));

                tm.getAllColumns().put(col.getColumnName(), col);
            }
        }

        String driverName = dbmd.getDriverName();
        try (ResultSet rs2 = dbmd.getIndexInfo(catalogName, schemaName, tableName, false, true)) {
            while (rs2.next()) {
                String indexName = rs2.getString("INDEX_NAME");
                String rawColName = rs2.getString("COLUMN_NAME");
                if (indexName == null || rawColName == null) {
                    continue;
                }
                String colName = rawColName.toUpperCase();
                ColumnMeta col = tm.getAllColumns().get(colName);

                if (tm.getAllIndexes().containsKey(indexName)) {
                    IndexMeta index = tm.getAllIndexes().get(indexName);
                    index.getValues().add(col);
                } else {
                    IndexMeta index = new IndexMeta();
                    index.setIndexName(indexName);
                    index.setNonUnique(rs2.getBoolean("NON_UNIQUE"));
                    index.setIndexQualifier(rs2.getString("INDEX_QUALIFIER"));
                    index.setType(rs2.getShort("TYPE"));
                    index.setOrdinalPosition(rs2.getShort("ORDINAL_POSITION"));
                    index.setAscOrDesc(rs2.getString("ASC_OR_DESC"));
                    index.setCardinality(rs2.getInt("CARDINALITY"));
                    index.getValues().add(col);
                    if ("PRIMARY".equalsIgnoreCase(indexName)
                            || (tableName + "_pkey").equalsIgnoreCase(indexName)) {
                        index.setIndextype(IndexType.PRIMARY);
                    } else if ("H2 JDBC Driver".equals(driverName)
                            && indexName.toUpperCase().startsWith("PRIMARY_KEY")) {
                        index.setIndextype(IndexType.PRIMARY);
                    } else if (driverName != null
                            && driverName.toLowerCase().contains("postgresql")
                            && (tableName + "_pkey").equalsIgnoreCase(indexName)) {
                        index.setIndextype(IndexType.PRIMARY);
                    } else if (!index.isNonUnique()) {
                        index.setIndextype(IndexType.Unique);
                    } else {
                        index.setIndextype(IndexType.Normal);
                    }
                    tm.getAllIndexes().put(indexName, index);
                }
            }
        }
        return tm;
    }
}
