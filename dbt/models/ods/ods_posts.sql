{{ config(
    alias='posts',
    materialized='incremental',
    unique_key='post_id',
    incremental_strategy='delete+insert',
    on_schema_change='fail',
    post_hook="
        DELETE FROM {{ this }} AS target
        WHERE NOT EXISTS (
            SELECT 1
            FROM {{ source('stg', 'posts_raw') }} AS raw
            JOIN {{ source('stg', 'current_batch') }} AS current
              ON current.batch_id = raw.batch_id
            WHERE raw.post_id::integer = target.post_id
        )
    "
) }}

WITH current_source AS (
    SELECT raw.*
    FROM {{ source('stg', 'posts_raw') }} AS raw
    JOIN {{ source('stg', 'current_batch') }} AS current
      ON current.batch_id = raw.batch_id
),
typed AS (
    SELECT
        post_id::integer AS post_id,
        user_id::integer AS user_id,
        trim(title) AS title,
        regexp_replace(body, '\r\n?', '\n', 'g') AS body,
        md5(jsonb_build_array(user_id::integer, trim(title), regexp_replace(body, '\r\n?', '\n', 'g'))::text) AS business_hash,
        batch_id AS last_batch_id,
        loaded_at
    FROM current_source
)
SELECT *
FROM typed
{% if is_incremental() %}
WHERE NOT EXISTS (
    SELECT 1
    FROM {{ this }} AS existing
    WHERE existing.post_id = typed.post_id
      AND existing.business_hash = typed.business_hash
)
{% endif %}
