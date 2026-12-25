create or replace table feature_learning_dev.subgroup_forecast_{flg}_{stage_name} 
partition by created_at as( 
select
    t1.* except(created_at,subgroup_up_rate),
    cast(t1.created_at as date) as created_at, 
    t2.subgroup_{flg}_rate,
    t2.size
from
    temp_folder.all_group_forecast_{flg}_{stage_name} as t1
left join 
    feature_learning_dev.final_all_group_{flg}_{stage_name}  as t2
    on t1.{flg}_{stage_name}_rule = t2.rule
)
/*
このクエリでteacher期間のグリーディングをスキップしてBQにテーブルを生成
test期間のみグリーディングを行い、上記テーブルに追記
*/