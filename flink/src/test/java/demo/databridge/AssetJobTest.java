package demo.databridge;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import javax.imageio.ImageIO;
import java.awt.image.BufferedImage;
import java.io.ByteArrayOutputStream;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class AssetJobTest {
    private static byte[] png(int... colors) throws Exception {
        BufferedImage image = new BufferedImage(colors.length, 1, BufferedImage.TYPE_INT_RGB);
        for (int x = 0; x < colors.length; x++) image.setRGB(x, 0, colors[x]);
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        ImageIO.write(image, "PNG", buffer);
        return buffer.toByteArray();
    }

    private static void put(Connection db, long id, byte[] bytes) throws Exception {
        try (var input = db.prepareStatement("""
                MERGE INTO demo_assets KEY(asset_id) VALUES (?, '照片', '一张图🌅', ?, '{"source":"相册"}')
                """)) {
            input.setLong(1, id);
            input.setBytes(2, bytes);
            input.executeUpdate();
        }
    }

    private static void schema(Statement sql) throws Exception {
        // H2 只替代数据库，向量保留为写入参数文本。Flink 在本机实际启动。
        sql.execute("""
                CREATE TABLE demo_assets(asset_id BIGINT PRIMARY KEY, category VARCHAR(32),
                  caption VARCHAR(512), image_bytes BLOB, metadata VARCHAR(1024))
                """);
        sql.execute("""
                CREATE TABLE demo_results(engine VARCHAR(16), asset_id BIGINT, width INT, height INT,
                  feature VARCHAR(128), result VARCHAR(1024), PRIMARY KEY(engine, asset_id))
                """);
    }

    @Test
    void runsFlinkAndRepairsMissingKeysAcrossSparseBatches() throws Exception {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL";
        AssetJob.Connections db = () -> DriverManager.getConnection(url);
        try (Connection fixture = db.open(); Statement sql = fixture.createStatement()) {
            schema(sql);
            assertEquals(0L, AssetJob.run(db, 1, 1, false).get("written_count"));
            put(fixture, 1, png(0x000102, 0x05ff01, 0x020203));
            put(fixture, 8, png(0xff8000));
            sql.execute("INSERT INTO demo_results(engine,asset_id,width) VALUES ('ray',1,99)");
            var first = AssetJob.run(db, 1, 1, false);
            assertEquals(1L, first.get("written_count"));
            assertEquals(1L, first.get("remaining_count"));
            try (ResultSet row = sql.executeQuery("SELECT * FROM demo_results WHERE engine='flink'")) {
                assertTrue(row.next());
                assertEquals(1L, row.getLong("asset_id"));
                assertEquals(3, row.getInt("width"));
                assertEquals(1, row.getInt("height"));
                assertEquals("[2.3333,86.0000,2.0000]", row.getString("feature"));
                var result = new ObjectMapper().readTree(row.getString("result"));
                assertEquals(4, result.get("caption_length").asInt());
                assertEquals("相册", result.get("source").asText());
            }
            assertEquals(1L, AssetJob.run(db, 1, 20, false).get("written_count"));
            assertEquals(0L, AssetJob.run(db, 1, 20, false).get("read_count"));

            // 在两个已完成的主键之间补一条，追加大主键，同时模拟一条旧结果缺失。
            put(fixture, 4, png(0x010203));
            put(fixture, Long.MAX_VALUE, png(0x0088ff));
            sql.execute("DELETE FROM demo_results WHERE engine='flink' AND asset_id=1");
            var added = AssetJob.run(db, 1, 20, false);
            assertEquals(3L, added.get("written_count"));
            assertEquals(0L, added.get("remaining_count"));
            put(fixture, 1, png(0x010203));
            assertEquals(0L, AssetJob.run(db, 3, 20, false).get("read_count"));
            assertEquals(4L, AssetJob.run(db, 3, 20, true).get("written_count"));
            try (ResultSet rows = sql.executeQuery("SELECT engine,width FROM demo_results WHERE asset_id=1 ORDER BY engine")) {
                assertTrue(rows.next());
                assertEquals("flink", rows.getString(1));
                assertEquals(1, rows.getInt(2));
                assertTrue(rows.next());
                assertEquals("ray", rows.getString(1));
                assertEquals(99, rows.getInt(2));
                assertFalse(rows.next());
            }
        }
    }

    @Test
    void resumesAfterBadInputIsCorrected() throws Exception {
        String url = "jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL";
        AssetJob.Connections db = () -> DriverManager.getConnection(url);
        try (Connection fixture = db.open(); Statement sql = fixture.createStatement()) {
            schema(sql);
            put(fixture, 5, png(0x010203));
            put(fixture, 9, new byte[] {0, 1, 2});
            assertEquals(1L, AssetJob.run(db, 1, 1, false).get("written_count"));
            Exception failure = assertThrows(Exception.class, () -> AssetJob.run(db, 1, 10, false));
            Throwable cause = failure;
            while (cause.getCause() != null) cause = cause.getCause();
            assertTrue(cause.getMessage().contains("asset_id=9"), cause.toString());
            put(fixture, 9, png(0xaabbcc));
            assertEquals(1L, AssetJob.run(db, 1, 10, false).get("written_count"));
            assertEquals(0L, AssetJob.run(db, 1, 10, false).get("remaining_count"));
        }
    }
}
