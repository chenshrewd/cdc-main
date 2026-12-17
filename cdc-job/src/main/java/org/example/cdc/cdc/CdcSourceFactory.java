package org.example.cdc.cdc;

import com.ververica.cdc.connectors.mysql.source.MySqlSource;
import org.example.cdc.config.DatabaseConfig;
import org.example.cdc.model.CdcEvent;
import org.example.cdc.service.CdcEventDeserializer;

import java.util.List;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.cdc
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:33:10
 * @Description: TODO
 * @Version: 1.0
 **/
public class CdcSourceFactory {

    public static MySqlSource<CdcEvent> create(
            DatabaseConfig db,
            List<String> tables,
            String serverId) {

        return MySqlSource.<CdcEvent>builder()
                .hostname(db.getHostname())
                .port(db.getPort())
                .databaseList(db.getDatabase())
                .tableList(tables.toArray(new String[0]))
                .username(db.getUsername())
                .password(db.getPassword())
                .deserializer(new CdcEventDeserializer())
                .serverTimeZone("UTC")
                .serverId(serverId)
                .build();
    }
}