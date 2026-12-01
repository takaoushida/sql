select
    created_at,
    stock_code,
    count(*) as cnt
from
    feature_learning_prd.ml_base
group by 1,2
having cnt > 1