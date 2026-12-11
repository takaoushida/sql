create or replace table stock_invest_lab.accuracy_feature_learning_up
partition by created_at as(
    select
        created_at,
        cast(forcast_up_rate * 100 as int64) as up_rate,
        count(stock_code) as ids,
        count(case when up_flg = 1 then stock_code end) as up_ids
    from
        temp_folder.feature_learning_up
    where
        created_at between '2025-04-01' and date_addd(current_date('Asia/Tokyo'),interval -120 day)
    group by 1,2 
);

create or replace table stock_invest_lab.accuracy_feature_learning_down
partition by created_at as(
    select
        created_at,
        cast(forcast_down_rate * 100 as int64) as down_rate,
        count(stock_code) as ids,
        count(case when down_flg = 1 then stock_code end) as down_ids
    from
        temp_folder.feature_learning_up
    where
        created_at between '2025-04-01' and date_addd(current_date('Asia/Tokyo'),interval -120 day)
    group by 1,2 
);
