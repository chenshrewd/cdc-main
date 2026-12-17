package org.example.cdc.job;

import lombok.extern.slf4j.Slf4j;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.example.cdc.builder.FlinkJobBuilder;
import org.example.cdc.builder.SyncPlan;
import org.example.cdc.builder.SyncRuleBuilder;
import org.example.cdc.config.ConfigLoader;
import org.example.cdc.config.PipelineConfig;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.job
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:11:05
 * @Description: TODO
 * @Version: 1.0
 **/
@Slf4j
public class CdcJobMain {

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            throw new IllegalArgumentException("Pipeline YAML path is required");
        }

        String yamlPath = args[0];
        log.info("=== Starting CDC Job ===");

        // 1️⃣ 加载配置
        PipelineConfig config = ConfigLoader.load(yamlPath);

        // 2️⃣ 构建同步计划
        SyncPlan plan = SyncRuleBuilder.build(config);

        // 3️⃣ 构建 Flink 任务
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(config.getParallelism());

        FlinkJobBuilder.build(env, config, plan);

        // 4️⃣ 执行
        env.execute(config.getPipelineName());
    }
}
