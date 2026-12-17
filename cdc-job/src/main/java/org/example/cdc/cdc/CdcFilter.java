package org.example.cdc.cdc;

import org.example.cdc.model.CdcEvent;

import java.util.Map;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.cdc
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:32:48
 * @Description: TODO
 * @Version: 1.0
 **/
public class CdcFilter {

    public static boolean filter(CdcEvent event) {
        Map<String, Object> data =
                event.getAfter() != null ? event.getAfter() : event.getBefore();

        if (data != null && "cdc_sync".equals(String.valueOf(data.get("_cdc_origin")))) {
            return false;
        }

        if ("config_dto_change_history".equals(event.getTable())) {
            return "r".equals(event.getOp()) || "c".equals(event.getOp());
        }

        return true;
    }
}