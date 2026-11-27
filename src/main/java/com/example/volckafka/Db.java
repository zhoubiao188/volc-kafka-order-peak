package com.example.volckafka;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.sql.Connection;
import java.sql.SQLException;

/** 连接池 + 全局常量。所有可调参数走 -D 系统属性，方便 bench 里换配置重跑。 */
public final class Db {

    public static final String TOPIC = "seckill-order";
    public static final int BUCKETS = 10;
    public static final String SKU = "1001";
    public static final String AMOUNT = "99.00";

    private static volatile HikariDataSource DS;

    private Db() {
    }

    public static synchronized void init(int poolSize) {
        if (DS != null) {
            return;
        }
        String url = System.getProperty("db.url",
                "jdbc:mysql://127.0.0.1:3307/volc_seckill"
                        + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai"
                        + "&rewriteBatchedStatements=true&useServerPrepStmts=true"
                        + "&cachePrepStmts=true&prepStmtCacheSize=1000&prepStmtCacheSqlLimit=2048");
        HikariConfig c = new HikariConfig();
        c.setJdbcUrl(url);
        c.setUsername(System.getProperty("db.user", "root"));
        c.setPassword(System.getProperty("db.pass", ""));
        c.setMaximumPoolSize(poolSize);
        c.setMinimumIdle(poolSize);
        c.setConnectionTimeout(5000);
        c.setPoolName("seckill-pool");
        DS = new HikariDataSource(c);
    }

    public static Connection get() throws SQLException {
        if (DS == null) {
            init(Integer.getInteger("db.pool", 20));
        }
        return DS.getConnection();
    }

    public static String bootstrap() {
        return System.getProperty("kafka.bootstrap", "127.0.0.1:19092");
    }
}
