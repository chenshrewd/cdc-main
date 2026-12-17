package org.example.cdc.config;

import lombok.Data;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.config
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:33:41
 * @Description: TODO
 * @Version: 1.0
 **/
@Data
public class SyncRule {
    private String direction; // AtoB / BtoA / both
    private String sourceTable;
    private String sinkTable;
}