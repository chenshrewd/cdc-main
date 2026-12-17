package org.example.cdc.config;

import lombok.Data;

import java.util.List;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.config
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:33:34
 * @Description: TODO
 * @Version: 1.0
 **/
@Data
public class PipelineConfig {
    private DatabaseConfig databaseA;
    private DatabaseConfig databaseB;
    private List<SyncRule> syncRules;

    private String pipelineName;
    private int parallelism = 1;
}
