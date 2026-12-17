package org.example.cdc.model;

import lombok.Data;

import java.io.Serial;
import java.io.Serializable;
import java.util.Map;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.model
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:33:57
 * @Description: TODO
 * @Version: 1.0
 **/
@Data
public class CdcEvent implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private String database;

    private String table;

    private String op;

    private Map<String, Object> before;

    private Map<String, Object> after;

    public CdcEvent() {

    }
}
