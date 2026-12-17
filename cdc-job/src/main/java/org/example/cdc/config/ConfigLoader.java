package org.example.cdc.config;

import org.apache.flink.shaded.jackson2.org.yaml.snakeyaml.Yaml;

import java.io.FileInputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.config
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:33:18
 * @Description: TODO
 * @Version: 1.0
 **/
public class ConfigLoader {

    @SuppressWarnings("unchecked")
    public static PipelineConfig load(String yamlPath) throws Exception {
        Yaml yaml = new Yaml();
        Map<String, Object> map;

        try (FileInputStream fis = new FileInputStream(yamlPath)) {
            map = yaml.load(fis);
        }

        PipelineConfig config = new PipelineConfig();

        // database-a
        config.setDatabaseA(parseDb((Map<String, Object>) map.get("database-a")));

        // database-b
        config.setDatabaseB(parseDb((Map<String, Object>) map.get("database-b")));

        // sync-rules
        config.setSyncRules(parseRules(map));

        // pipeline
        Map<String, Object> pipeline = (Map<String, Object>) map.getOrDefault("pipeline", new HashMap<>());
        config.setPipelineName((String) pipeline.getOrDefault("name", "cdc-job"));
        config.setParallelism((int) pipeline.getOrDefault("parallelism", 1));

        return config;
    }

    private static DatabaseConfig parseDb(Map<String, Object> map) {
        DatabaseConfig db = new DatabaseConfig();
        db.setHostname((String) map.get("hostname"));
        db.setPort((int) map.getOrDefault("port", 3306));
        db.setUsername((String) map.get("username"));
        db.setPassword((String) map.get("password"));
        db.setDatabase((String) map.get("database"));
        return db;
    }

    private static List<SyncRule> parseRules(Map<String, Object> root) {
        List<SyncRule> result = new ArrayList<>();

        // 1️⃣ 优先 sync-rules
        List<Map<String, Object>> rules =
                (List<Map<String, Object>>) root.get("sync-rules");

        if (rules != null && !rules.isEmpty()) {
            for (Map<String, Object> r : rules) {
                SyncRule rule = new SyncRule();

                // direction 默认 both
                String direction = (String) r.getOrDefault("direction", "both");

                String source = (String) r.get("source-table");
                if (source == null) {
                    throw new IllegalArgumentException("sync-rule missing source-table");
                }

                // sinkTable 默认 = source
                String sink = (String) r.getOrDefault("sink-table", source);

                rule.setDirection(direction);
                rule.setSourceTable(source);
                rule.setSinkTable(sink);

                result.add(rule);
            }
            return result;
        }

        // 2️⃣ 向后兼容 tables
        List<Map<String, Object>> tables =
                (List<Map<String, Object>>) root.get("tables");

        if (tables != null && !tables.isEmpty()) {
            for (Map<String, Object> t : tables) {
                String name = (String) t.get("name");
                if (name == null) continue;

                SyncRule rule = new SyncRule();
                rule.setDirection("both");
                rule.setSourceTable(name);
                rule.setSinkTable(name);

                result.add(rule);
            }
        }

        return result;
    }
}
