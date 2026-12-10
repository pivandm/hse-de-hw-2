\echo 'Прогресс пакетов'
SELECT batch_id, snapshot_at, row_count, source_sha256, built_at IS NOT NULL AS completed
FROM stg.batches
ORDER BY snapshot_at;

\echo 'Количество и уникальность по слоям'
SELECT
    (SELECT count(*) FROM stg.posts_raw) AS stg_rows,
    (SELECT count(*) FROM ods.posts) AS ods_rows,
    (SELECT count(DISTINCT post_id) FROM ods.posts) AS ods_unique_post_id,
    (SELECT count(*) FROM dds.posts_history) AS history_rows,
    (SELECT count(*) FROM dds.posts_history WHERE dbt_valid_to IS NULL) AS current_versions;

\echo 'Инкремент: неизменённый, изменённый и новый пост'
SELECT post_id, last_batch_id, title
FROM ods.posts
WHERE post_id IN (1, 2, 101)
ORDER BY post_id;

\echo 'SCD2: изменение, удаление и добавление'
SELECT post_id, title, dbt_valid_from, dbt_valid_to
FROM dds.posts_history
WHERE post_id IN (2, 100, 101)
ORDER BY post_id, dbt_valid_from;

\echo 'Проверка актуальности и пересечения интервалов'
SELECT count(*) AS posts_with_invalid_current_count
FROM (
    SELECT post_id
    FROM dds.posts_history
    GROUP BY post_id
    HAVING count(*) FILTER (WHERE dbt_valid_to IS NULL) > 1
) AS invalid_current;

SELECT count(*) AS overlapping_intervals
FROM dds.posts_history AS a
JOIN dds.posts_history AS b
  ON a.post_id = b.post_id
 AND a.dbt_scd_id <> b.dbt_scd_id
 AND a.dbt_valid_from < coalesce(b.dbt_valid_to, 'infinity'::timestamptz)
 AND b.dbt_valid_from < coalesce(a.dbt_valid_to, 'infinity'::timestamptz);
