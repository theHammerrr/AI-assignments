"""Validate the course fixture after each build."""
from check_exercise import con, RAW_REVIEWS
from collections import Counter

with con() as c:
    def row(sql):
        return c.execute(sql).fetchone()

    for table in ('raw.orders', 'staging.stg_orders', 'marts.fct_orders'):
        counts = row(f'select count(*), count(distinct order_id) from {table}')
        print(table, counts)
        expected = 549 if table == 'marts.fct_orders' else 600
        assert counts == (expected, expected)
    assert row('select count(*) from marts.fct_orders anti join staging.stg_customers using(customer_id)') == (0,)
    counts = row("""select count(*), count(*) filter(where rating between 1 and 5),
        count(*) filter(where rating between 1 and 5 and trim(text) <> ''),
        (select count(*) from staging.stg_reviews) from raw.reviews""")
    print('raw / rating / text / unique', counts)
    assert counts == (310, 304, 298, 289)
    sales = row("select count(*), sum(amount) from marts.fct_orders where status='paid'")
    print('paid / ILS', sales)
    assert sales[0] == 402 and str(sales[1]) == '97210.10'
    assert row('select sum(paid_orders), sum(revenue) from marts.mart_product_reviews') == sales
    tags = c.execute("""select r.review_id, t.value from raw.reviews r
        join raw.reviews__tags t on r._dlt_id=t._dlt_parent_id""").fetchall()
    print('tags', len(tags))
    assert Counter(tags) == Counter((r['review_id'], t) for r in RAW_REVIEWS for t in r['tags'])
    assert row('select count(*) from raw.reviews__tags')[0] == len(tags)
