-- Human traffic only. Bots stay in silver.std_page_views.
select
    page_view_id
    , article_id
    , user_id
    , session_id
    , viewed_at
    , viewed_date_wib
    , device_type
    , traffic_channel
    , row_number() over (partition by session_id order by viewed_at, page_view_id) as view_order_in_session
from silver.std_page_views
where not is_bot
