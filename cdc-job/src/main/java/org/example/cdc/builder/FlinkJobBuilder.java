package org.example.cdc.builder;

import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.example.cdc.cdc.CdcFilter;
import org.example.cdc.cdc.CdcSinkFactory;
import org.example.cdc.cdc.CdcSourceFactory;
import org.example.cdc.config.PipelineConfig;
import org.example.cdc.model.CdcEvent;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.builder
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:32:19
 * @Description: TODO
 * @Version: 1.0
 **/
public class FlinkJobBuilder {

    public static void build(StreamExecutionEnvironment env,
                             PipelineConfig config,
                             SyncPlan plan) {

        buildAToB(env, config, plan);
        buildBToA(env, config, plan);
    }

    private static void buildAToB(StreamExecutionEnvironment env,
                                  PipelineConfig config,
                                  SyncPlan plan) {

        if (plan.getAToBPatterns().isEmpty()) return;

        MySqlSource<CdcEvent> source = CdcSourceFactory.create(
                config.getDatabaseA(),
                plan.getAToBPatterns(),
                "5400-5404"
        );

        DataStream<CdcEvent> stream = env.fromSource(
                source, WatermarkStrategy.noWatermarks(), "CDC-A");

        stream
                .filter(CdcFilter::filter)
                .addSink(CdcSinkFactory.create(
                        config.getDatabaseB(),
                        plan.getAToBMapping()
                ));
    }

    private static void buildBToA(StreamExecutionEnvironment env,
                                  PipelineConfig config,
                                  SyncPlan plan) {

        if (plan.getBToAPatterns().isEmpty()) return;

        MySqlSource<CdcEvent> source = CdcSourceFactory.create(
                config.getDatabaseB(),
                plan.getBToAPatterns(),
                "5500-5504"
        );

        DataStream<CdcEvent> stream = env.fromSource(
                source, WatermarkStrategy.noWatermarks(), "CDC-B");

        stream
                .filter(CdcFilter::filter)
                .addSink(CdcSinkFactory.create(
                        config.getDatabaseA(),
                        plan.getBToAMapping()
                ));
    }
}