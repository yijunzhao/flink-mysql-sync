package com.example.flink.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 数据源位置信息（用于断点续传）
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SourcePosition implements Serializable {
    private static final long serialVersionUID = 1L;

    /** Binlog 文件名 */
    private String binlogFilename;

    /** Binlog 位置 */
    private Long binlogPosition;

    /** GTID 集合 */
    private String gtidSet;

    /** 时间戳（用于 timestamp 启动模式） */
    private Long tsMs;

    @Override
    public String toString() {
        return String.format("SourcePosition{binlogFilename='%s', binlogPosition=%d, gtidSet='%s', tsMs=%d}",
                binlogFilename, binlogPosition, gtidSet, tsMs);
    }
}
