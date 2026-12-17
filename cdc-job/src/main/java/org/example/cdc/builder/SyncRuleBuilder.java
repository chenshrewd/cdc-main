package org.example.cdc.builder;

import org.example.cdc.config.PipelineConfig;
import org.example.cdc.config.SyncRule;

/**
 * @BelongsProject: cdc-main
 * @belongsPackage: org.example.cdc.builder
 * @Author: shrewd
 * @CreateTime: 2026-03-18   20:32:41
 * @Description: TODO
 * @Version: 1.0
 **/
public class SyncRuleBuilder {

    public static SyncPlan build(PipelineConfig config) {
        SyncPlan plan = new SyncPlan();

        String dbA = config.getDatabaseA().getDatabase();
        String dbB = config.getDatabaseB().getDatabase();

        for (SyncRule rule : config.getSyncRules()) {
            boolean regex = isRegex(rule.getSourceTable());

            // A → B
            if (isAtoB(rule)) {
                String source = dbA + "." + rule.getSourceTable();
                plan.getAToBPatterns().add(source);

                if (!regex) {
                    String target = dbB + "." + rule.getSinkTable();
                    plan.getAToBMapping().put(source, target);
                }
            }

            // B → A
            if (isBtoA(rule)) {
                if ("both".equalsIgnoreCase(rule.getDirection())) {
                    String source = dbB + "." + rule.getSinkTable();
                    plan.getBToAPatterns().add(source);

                    if (!regex && !isRegex(rule.getSinkTable())) {
                        String target = dbA + "." + rule.getSourceTable();
                        plan.getBToAMapping().put(source, target);
                    }
                } else {
                    String source = dbB + "." + rule.getSourceTable();
                    plan.getBToAPatterns().add(source);

                    if (!regex) {
                        String target = dbA + "." + rule.getSinkTable();
                        plan.getBToAMapping().put(source, target);
                    }
                }

            }
        }

        return plan;
    }

    private static boolean isAtoB(SyncRule rule) {
        return "AtoB".equalsIgnoreCase(rule.getDirection())
                || "both".equalsIgnoreCase(rule.getDirection());
    }

    private static boolean isBtoA(SyncRule rule) {
        return "BtoA".equalsIgnoreCase(rule.getDirection())
                || "both".equalsIgnoreCase(rule.getDirection());
    }

    private static boolean isRegex(String pattern) {
        return pattern != null && pattern.matches(".*[.*+?|\\[\\](){}^$\\\\].*");
    }
}
