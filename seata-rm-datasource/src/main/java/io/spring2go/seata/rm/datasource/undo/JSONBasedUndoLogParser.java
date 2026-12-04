package io.spring2go.seata.rm.datasource.undo;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.serializer.SerializerFeature;
import io.spring2go.seata.rm.datasource.sql.struct.Field;
import io.spring2go.seata.rm.datasource.sql.struct.Row;
import io.spring2go.seata.rm.datasource.sql.struct.TableRecords;

import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.List;

/**
 * Created by william on May, 2020
 */
public class JSONBasedUndoLogParser implements UndoLogParser {
    public static final String DATE_FORMAT = "yyyy-MM-dd HH:mm:ss.SSS";

    private static final DateTimeFormatter TIMESTAMP_MS_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
    private static final DateTimeFormatter TIMESTAMP_SEC_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final DateTimeFormatter TIME_MS_FORMATTER =
            DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static final DateTimeFormatter TIME_SEC_FORMATTER =
            DateTimeFormatter.ofPattern("HH:mm:ss");

    @Override
    public String encode(BranchUndoLog branchUndoLog) {
        return JSON.toJSONStringWithDateFormat(branchUndoLog, DATE_FORMAT, SerializerFeature.WriteDateUseDateFormat);
    }

    @Override
    public BranchUndoLog decode(String text) {
        BranchUndoLog branchUndoLog = JSON.parseObject(text, BranchUndoLog.class);
        normalizeBranchUndoLog(branchUndoLog);
        return branchUndoLog;
    }

    private void normalizeBranchUndoLog(BranchUndoLog branchUndoLog) {
        if (branchUndoLog == null || branchUndoLog.getSqlUndoLogs() == null) {
            return;
        }
        for (SQLUndoLog sqlUndoLog : branchUndoLog.getSqlUndoLogs()) {
            if (sqlUndoLog == null) {
                continue;
            }
            normalizeTableRecords(sqlUndoLog.getBeforeImage());
            normalizeTableRecords(sqlUndoLog.getAfterImage());
        }
    }

    private void normalizeTableRecords(TableRecords tableRecords) {
        if (tableRecords == null || tableRecords.getRows() == null) {
            return;
        }
        for (Row row : tableRecords.getRows()) {
            if (row == null || row.getFields() == null) {
                continue;
            }
            for (Field field : row.getFields()) {
                normalizeFieldValue(field);
            }
        }
    }

    private void normalizeFieldValue(Field field) {
        if (field == null || field.getValue() == null) {
            return;
        }
        Object value = field.getValue();
        int jdbcType = field.getType();
        switch (jdbcType) {
            case Types.TIMESTAMP:
            case Types.TIMESTAMP_WITH_TIMEZONE:
                field.setValue(toTimestamp(value));
                break;
            case Types.DATE:
                field.setValue(toSqlDate(value));
                break;
            case Types.TIME:
            case Types.TIME_WITH_TIMEZONE:
                field.setValue(toSqlTime(value));
                break;
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
            case Types.BLOB:
                if (value instanceof String) {
                    field.setValue(Base64.getDecoder().decode((String) value));
                }
                break;
            default:
                break;
        }
    }

    private Object toTimestamp(Object value) {
        if (value instanceof Timestamp) {
            return value;
        }
        if (value instanceof java.util.Date) {
            return new Timestamp(((java.util.Date) value).getTime());
        }
        if (value instanceof Number) {
            return new Timestamp(((Number) value).longValue());
        }
        if (value instanceof String) {
            String text = ((String) value).trim();
            LocalDateTime ldt = tryParseDateTime(text);
            if (ldt != null) {
                return Timestamp.valueOf(ldt);
            }
            return Timestamp.valueOf(text);
        }
        return value;
    }

    private Object toSqlDate(Object value) {
        if (value instanceof Date) {
            return value;
        }
        if (value instanceof java.util.Date) {
            return new Date(((java.util.Date) value).getTime());
        }
        if (value instanceof Number) {
            return new Date(((Number) value).longValue());
        }
        if (value instanceof String) {
            String text = ((String) value).trim();
            LocalDateTime ldt = tryParseDateTime(text);
            if (ldt != null) {
                return Date.valueOf(ldt.toLocalDate());
            }
            return Date.valueOf(LocalDate.parse(text, DATE_FORMATTER));
        }
        return value;
    }

    private Object toSqlTime(Object value) {
        if (value instanceof Time) {
            return value;
        }
        if (value instanceof java.util.Date) {
            return new Time(((java.util.Date) value).getTime());
        }
        if (value instanceof Number) {
            return new Time(((Number) value).longValue());
        }
        if (value instanceof String) {
            String text = ((String) value).trim();
            LocalDateTime ldt = tryParseDateTime(text);
            if (ldt != null) {
                return new Time(Timestamp.valueOf(ldt).getTime());
            }
            LocalTime lt = tryParseTime(text);
            if (lt != null) {
                return new Time(Timestamp.valueOf(LocalDateTime.of(LocalDate.of(1970, 1, 1), lt)).getTime());
            }
            return Time.valueOf(text);
        }
        return value;
    }

    private LocalDateTime tryParseDateTime(String text) {
        try {
            return LocalDateTime.parse(text, TIMESTAMP_MS_FORMATTER);
        } catch (Exception ignored) {
        }
        try {
            return LocalDateTime.parse(text, TIMESTAMP_SEC_FORMATTER);
        } catch (Exception ignored) {
        }
        return null;
    }

    private LocalTime tryParseTime(String text) {
        try {
            return LocalTime.parse(text, TIME_MS_FORMATTER);
        } catch (Exception ignored) {
        }
        try {
            return LocalTime.parse(text, TIME_SEC_FORMATTER);
        } catch (Exception ignored) {
        }
        return null;
    }
}
