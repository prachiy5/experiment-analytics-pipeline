select
    user_id::varchar                as user_id,
    signup_date::date               as signup_date,
    upper(country)::varchar         as country,
    lower(primary_platform)::varchar as primary_platform
from {{ source('raw_users', 'users') }}
