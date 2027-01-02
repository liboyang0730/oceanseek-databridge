-- 从源表出发，即使某张图片四个引擎都漏掉了，也会出现在结果里。
-- 每个引擎对同一张图片至多保留一条记录，由联合主键保证。
SELECT a.asset_id,
       COUNT(r.engine) AS engine_count,
       COUNT(DISTINCT r.width, r.height) AS size_count,
       MAX(L2_DISTANCE(r.feature, ref.feature)) AS max_distance
FROM demo_assets AS a
LEFT JOIN demo_results AS ref
  ON ref.asset_id = a.asset_id AND ref.engine = 'ray'
LEFT JOIN demo_results AS r
  ON r.asset_id = a.asset_id AND r.engine IN ('ray', 'daft', 'spark', 'flink')
GROUP BY a.asset_id
HAVING engine_count <> 4 OR size_count <> 1
    OR max_distance IS NULL OR max_distance >= 0.00012
ORDER BY a.asset_id;
