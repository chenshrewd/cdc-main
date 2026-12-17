package org.example.cdc.config;

import lombok.Data;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.config
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:33:27
 * @Description: TODO
 * @Version: 1.0
 **/
@Data
public class DatabaseConfig {
    private String hostname;
    private int port = 3306;
    private String username;
    private String password;
    private String database;
}