with
true_percent as(
    select
        cast(origin_{flg}_rate * 100 as int64) as forecast_rate,
        count(case when {flg}_flg = 1 then stock_code end) / count(stock_code) as subgroup_{flg}_rate,
    from
        temp_folder.all_group_forecast_{flg}_{stage_name}
    where
        created_at between '{TEACHER_START_DATE_STR}' and '{TEACHER_END_DATE_STR}'
    group by 1
)
select
    t1.rule,
    t1.origin_{flg}_rate,
    t2.origin_{flg}_size,
    t2.subgroup_{flg}_rate,
    count(*) as subgroup_{flg}_size
from
    feature_learning_dev.origin_all_group_depth4_{flg}_{stage_name} as t1
left join   
    true_percent as t2
    on cast(t1.{flg}_rate * 100 as int64) = t2.forecast_rate
group by 1,2,3