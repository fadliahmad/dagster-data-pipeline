with spend as (
    select
        date_trunc('month', spend_date)::date as month
        , traffic_channel
        , sum(impressions)::bigint as impressions
        , sum(clicks)::bigint as clicks
        , sum(spend_idr)::bigint as spend_idr
    from silver.std_ad_spend
    group by all
)

-- A session belongs to the channel of its first page view.
, sessions as (
    select
        date_trunc('month', viewed_date_wib)::date as month
        , traffic_channel
        , count(*) as sessions
    from gold.fct_page_views
    where view_order_in_session = 1
    group by all
)

select
    month
    , traffic_channel
    , p.impressions
    , p.clicks
    , p.spend_idr
    , coalesce(s.sessions, 0) as sessions
    -- All sessions of the channel, paid and organic.
    , round(p.spend_idr / nullif(s.sessions, 0))::bigint as spend_per_session_idr
from spend as p
left join sessions as s
    using (month, traffic_channel)
