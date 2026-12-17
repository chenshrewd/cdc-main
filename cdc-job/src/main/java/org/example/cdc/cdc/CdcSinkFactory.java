package org.example.cdc.cdc;

import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.example.cdc.config.DatabaseConfig;
import org.example.cdc.model.CdcEvent;
import org.example.cdc.service.CdcSinkFunction;

import java.util.Map;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.cdc
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:33:00
 * @Description: TODO
 * @Version: 1.0
 **/
public class CdcSinkFactory {

    public static SinkFunction<CdcEvent> create(
            DatabaseConfig db,
            Map<String, String> mapping) {

        String url = String.format(
                "jdbc:mysql://%s:%d?useSSL=false&allowPublicKeyRetrieval=true",
                db.getHostname(), db.getPort());

        return new CdcSinkFunction(
                url,
                db.getUsername(),
                db.getPassword(),
                mapping,
                db.getDatabase()
        );
    }
}