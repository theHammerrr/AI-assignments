-- Aggregate each side first so reviews cannot multiply paid orders.
with reviews as (
    select product_id, count(*) as review_count, round(avg(rating), 2) as avg_rating,
           count(*) filter (where rating <= 2) as negative_reviews
    from {{ ref('stg_reviews') }}
    group by product_id
), sales as (
    select product_id, count(*) as paid_orders, sum(amount) as revenue
    from {{ ref('fct_orders') }}
    where status = 'paid'
    group by product_id
)
select p.product_id, p.product_name, p.category,
       coalesce(r.review_count, 0) as review_count, r.avg_rating,
       coalesce(r.negative_reviews, 0) as negative_reviews,
       coalesce(s.paid_orders, 0) as paid_orders, coalesce(s.revenue, 0) as revenue
from {{ ref('stg_products') }} p
left join reviews r using (product_id)
left join sales s using (product_id)
