package demo.databridge;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

import javax.imageio.ImageIO;
import java.awt.image.BufferedImage;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.Serializable;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Map;

/** 每轮读取有限的图片记录，以已提交的结果主键判断下一轮需要补哪些数据。 */
public final class AssetJob {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String MISSING = """
            AND NOT EXISTS (SELECT 1 FROM demo_results r
                            WHERE r.engine = 'flink' AND r.asset_id = a.asset_id)
            """;
    private static final String UPSERT = """
            INSERT INTO demo_results (engine, asset_id, width, height, feature, result)
            VALUES ('flink', ?, ?, ?, ?, ?)
            ON DUPLICATE KEY UPDATE width=VALUES(width), height=VALUES(height),
            feature=VALUES(feature), result=VALUES(result)
            """;

    @FunctionalInterface
    interface Connections extends Serializable {
        Connection open() throws SQLException;
    }

    // 只序列化创建连接的方法，凭据始终从执行进程的环境读取。
    private static Connection connect() throws SQLException {
        String url = "jdbc:mysql://" + env("HOST") + ":" + Integer.parseInt(env("PORT"))
                + "/" + env("DATABASE") + "?characterEncoding=UTF-8&connectTimeout=10000&socketTimeout=60000";
        return DriverManager.getConnection(url, env("USER"), env("PASSWORD"));
    }

    private static String env(String key) {
        String value = System.getenv("OCEANSEEK_" + key);
        if (value == null) throw new IllegalArgumentException("缺少 OCEANSEEK_" + key);
        return value;
    }

    public static final class Asset {
        public long id;
        public String category;
        public String caption;
        public byte[] png;
        public String metadata;
    }

    public static final class Features {
        public long id;
        public int width;
        public int height;
        public String vector;
        public String result;
    }

    private static final class Scan extends RichFlatMapFunction<Long, Asset> {
        private final Connections db;
        private final int pageSize;
        private final long maxRows;
        private final boolean replay;

        Scan(Connections db, int pageSize, long maxRows, boolean replay) {
            this.db = db;
            this.pageSize = pageSize;
            this.maxRows = maxRows;
            this.replay = replay;
        }

        @Override
        public void flatMap(Long upper, Collector<Asset> out) throws SQLException {
            var count = getRuntimeContext().getLongCounter("assets_read");
            String sql = """
                    SELECT a.asset_id, a.category, a.caption, a.image_bytes, a.metadata
                    FROM demo_assets a WHERE a.asset_id > ? AND a.asset_id <= ?
                    """ + (replay ? "" : MISSING) + " ORDER BY a.asset_id LIMIT ?";
            long after = 0;
            long remaining = maxRows;
            try (Connection connection = db.open(); PreparedStatement page = connection.prepareStatement(sql)) {
                while (after < upper && remaining > 0) {
                    page.setLong(1, after);
                    page.setLong(2, upper);
                    page.setInt(3, (int) Math.min(remaining, pageSize));
                    try (ResultSet rows = page.executeQuery()) {
                        if (!rows.next()) break;
                        do {
                            Asset asset = new Asset();
                            asset.id = rows.getLong(1);
                            asset.category = rows.getString(2);
                            asset.caption = rows.getString(3);
                            asset.png = rows.getBytes(4);
                            asset.metadata = rows.getString(5);
                            out.collect(asset);
                            count.add(1L);
                            after = asset.id;
                            remaining--;
                        } while (rows.next());
                    }
                }
            }
        }
    }

    static Features extract(Asset asset) throws IOException {
        BufferedImage image = ImageIO.read(new ByteArrayInputStream(asset.png));
        if (image == null) throw new IOException("无法解码图片，asset_id=" + asset.id);
        Features out = new Features();
        out.id = asset.id;
        out.width = image.getWidth();
        out.height = image.getHeight();
        long r = 0, g = 0, b = 0;
        for (int y = 0; y < out.height; y++) {
            for (int x = 0; x < out.width; x++) {
                int rgb = image.getRGB(x, y);
                r += rgb >>> 16 & 255;
                g += rgb >>> 8 & 255;
                b += rgb & 255;
            }
        }
        long pixels = (long) out.width * out.height;
        out.vector = "[" + mean(r, pixels) + "," + mean(g, pixels) + "," + mean(b, pixels) + "]";
        JsonNode source = JSON.readTree(asset.metadata).path("source");
        out.result = JSON.writeValueAsString(Map.of(
                "category", asset.category,
                "caption_length", asset.caption.codePointCount(0, asset.caption.length()),
                "source", source.isMissingNode() || source.isNull() ? "demo_assets" : source));
        return out;
    }

    private static String mean(long sum, long size) {
        // 和 Python round(float, 4) 一样，对实际双精度值执行偶数舍入。
        return new BigDecimal((double) sum / size).setScale(4, RoundingMode.HALF_EVEN).toPlainString();
    }

    private static final class ResultSink implements Sink<Features> {
        private final Connections db;

        ResultSink(Connections db) {
            this.db = db;
        }

        @Override
        public SinkWriter<Features> createWriter(InitContext context) throws IOException {
            try {
                return new Writer(db.open());
            } catch (SQLException error) {
                throw new IOException("无法建立结果写入连接", error);
            }
        }
    }

    private static final class Writer implements SinkWriter<Features> {
        private final Connection connection;

        Writer(Connection connection) {
            this.connection = connection;
        }

        @Override
        public void write(Features row, Context context) throws IOException {
            // JDBC 默认自动提交，每个主键单独完成。失败后已提交的主键可以直接跳过。
            try (PreparedStatement statement = connection.prepareStatement(UPSERT)) {
                statement.setLong(1, row.id);
                statement.setInt(2, row.width);
                statement.setInt(3, row.height);
                statement.setString(4, row.vector);
                statement.setString(5, row.result);
                statement.executeUpdate();
            } catch (SQLException error) {
                throw new IOException("写入失败，asset_id=" + row.id, error);
            }
        }

        @Override
        public void flush(boolean endOfInput) {}

        @Override
        public void close() throws SQLException {
            connection.close();
        }
    }

    private static long scalar(Connections db, String sql, Long upper) throws SQLException {
        try (Connection c = db.open(); PreparedStatement query = c.prepareStatement(sql)) {
            if (upper != null) query.setLong(1, upper);
            try (ResultSet rows = query.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        }
    }

    static Map<String, Object> run(Connections db, int pageSize, long maxRows, boolean replay) throws Exception {
        if (pageSize <= 0 || maxRows <= 0) throw new IllegalArgumentException("页大小和本轮上限须为正数");
        long upper = scalar(db, "SELECT COALESCE(MAX(asset_id), 0) FROM demo_assets", null);
        String pending = "SELECT COUNT(*) FROM demo_assets a WHERE a.asset_id <= ? " + MISSING;
        long before = scalar(db, pending, upper);
        long read = 0;
        if (upper > 0 && (replay || before > 0)) {
            StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(1);
            env.fromData(upper)
                    .flatMap(new Scan(db, pageSize, maxRows, replay)).name("OceanSeek input pages")
                    .keyBy(asset -> asset.id)
                    .map(AssetJob::extract).name("RGB and caption metrics")
                    .sinkTo(new ResultSink(db)).name("OceanSeek upsert by asset ID");
            JobExecutionResult completed = env.execute("OceanSeek DataBridge");
            read = completed.getAccumulatorResult("assets_read");
        }
        long after = scalar(db, pending, upper);
        if (!replay && (read != Math.min(before, maxRows) || before - after != read)) {
            throw new IllegalStateException("缺失结果数与本轮成功处理数不一致，请检查并发写入");
        }
        return Map.of("engine", "flink", "upper_asset_id", upper, "replay", replay,
                "read_count", read, "written_count", read, "remaining_count", after);
    }

    public static void main(String[] args) {
        System.setProperty("java.awt.headless", "true");
        int pageSize = 32;
        long maxRows = Long.MAX_VALUE;
        boolean replay = false;
        try {
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--page-size" -> pageSize = Integer.parseInt(args[++i]);
                    case "--max-rows" -> maxRows = Long.parseLong(args[++i]);
                    case "--replay" -> replay = true;
                    case "--help" -> {
                        System.out.println("java -jar oceanseek-flink.jar [--page-size N] [--max-rows N] [--replay]");
                        return;
                    }
                    default -> throw new IllegalArgumentException();
                }
            }
            System.out.println(JSON.writeValueAsString(run(AssetJob::connect, pageSize, maxRows, replay)));
        } catch (Exception failure) {
            Throwable cause = failure;
            while (cause.getCause() != null) cause = cause.getCause();
            String code = cause instanceof SQLException err ? " SQL=" + err.getErrorCode() : "";
            System.err.println("运行失败 " + cause.getClass().getSimpleName() + code
                    + "，请检查参数、连接配置和 PNG 数据，修复后重跑。");
            System.exit(1);
        }
    }
}
