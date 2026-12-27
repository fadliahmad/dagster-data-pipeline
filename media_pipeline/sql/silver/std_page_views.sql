-- The tracker delivers at least once, so one event can arrive under several ids.
-- An event is identified by what happened, not by the source id.
with events as (
    select *
    from bronze.page_views
    qualify row_number() over (partition by session_id, article_id, viewed_at order by id) = 1
)

, parsed as (
    select *, regexp_extract(referrer, '^https?://([^/]+)', 1) as referrer_host
    from events
)

select
    id as page_view_id
    , article_id
    , user_id
    , session_id
    , viewed_at
    , (viewed_at at time zone 'Asia/Jakarta')::date as viewed_date_wib
    , coalesce(regexp_matches(lower(user_agent), 'bot|crawler|spider|curl|python-requests'), false) as is_bot
    , case
        when user_agent like 'NewsApp%' then 'app'
        when regexp_matches(user_agent, 'Mobile|iPhone|Android') then 'mobile_web'
        else 'desktop_web'
    end as device_type
    , case
        when referrer is null then 'direct'
        when referrer_host in ('www.google.com', 'news.google.com') then 'search'
        when referrer_host in ('www.facebook.com', 't.co', 'www.instagram.com', 'www.tiktok.com') then 'social'
        else 'other'
    end as traffic_channel
from parsed
