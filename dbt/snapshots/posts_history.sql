{% snapshot posts_history %}
{{ config(
    target_schema='dds',
    unique_key='post_id',
    strategy='check',
    check_cols=['business_hash'],
    invalidate_hard_deletes=true
) }}
SELECT * FROM {{ ref('ods_posts') }}
{% endsnapshot %}
