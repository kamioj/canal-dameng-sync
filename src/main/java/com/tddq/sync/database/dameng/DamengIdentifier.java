package com.tddq.sync.database.dameng;

import com.tddq.sync.config.SyncConfig;

/**
 * 达梦数据库标识符处理工具。
 * 根据配置决定是否将标识符（表名、列名）转为大写，并用双引号包裹。
 */
public final class DamengIdentifier {

    private DamengIdentifier() {}

    /**
     * 引用标识符（表名或列名），根据配置决定是否转大写。
     * 例如：quote("typecode") -> "\"TYPECODE\"" 或 "\"typecode\""
     */
    public static String quote(String identifier) {
        if (identifier == null) {
            return null;
        }
        if (SyncConfig.getInstance().isDamengTableUppercase()) {
            return "\"" + identifier.toUpperCase() + "\"";
        }
        return "\"" + identifier + "\"";
    }

    /**
     * 转换标识符（不加引号），根据配置决定是否转大写。
     */
    public static String convert(String identifier) {
        if (identifier == null) {
            return null;
        }
        if (SyncConfig.getInstance().isDamengTableUppercase()) {
            return identifier.toUpperCase();
        }
        return identifier;
    }
}
