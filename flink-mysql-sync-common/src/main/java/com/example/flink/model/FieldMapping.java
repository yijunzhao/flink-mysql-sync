package com.example.flink.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * 字段映射配置
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FieldMapping implements Serializable {
    private static final long serialVersionUID = 1L;

    /** 源字段名 */
    private String sourceField;

    /** 目标字段名 */
    private String targetField;

    /** 字段类型 */
    private String fieldType;

    /** 是否主键 */
    private boolean primaryKey;

    /** 是否忽略 */
    private boolean ignored;

    public FieldMapping(String sourceField, String targetField) {
        this.sourceField = sourceField;
        this.targetField = targetField;
        this.primaryKey = false;
        this.ignored = false;
    }
}
