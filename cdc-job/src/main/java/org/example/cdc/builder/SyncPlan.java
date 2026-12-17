package org.example.cdc.builder;

import lombok.Data;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.builder
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:32:32
 * @Description: TODO
 * @Version: 1.0
 **/
@Data
public class SyncPlan {
    private List<String> aToBPatterns = new ArrayList<>();
    private Map<String, String> aToBMapping = new HashMap<>();

    private List<String> bToAPatterns = new ArrayList<>();
    private Map<String, String> bToAMapping = new HashMap<>();
}