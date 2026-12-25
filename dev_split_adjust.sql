
create or replace table feature_learning_dev.split_adjust as 
with
delisting_tb as(
    select
        * except(date),
        cast(date as date) as created_at,
    from
        stock_data.delisting_tables
),
delisting_stock_code as(
    select
        distinct
        stock_code
    from
        delisting_tb
),
delisting_mst as(
    select
        stock_code
    from
        `stock_data_mst.delisting_20*`
    where
        end_date <= current_date('Asia/Tokyo')
),
tokyo_01 as(
    select
        t1.* except(date),
        cast(date as date) as created_at,
    from
        stock_data.tokyo_01 as t1
    left join
        delisting_mst as t2
        on t1.stock_code = t2.stock_code
    left join
        delisting_stock_code as t3
        on t1.stock_code = t3.stock_code
    where
        t2.stock_code is null and t3.stock_code is null
),
all_stock_data as(
    select * from tokyo_01 union all
    select * from delisting_tb
),
date_tb as(
    select
        distinct
        created_at,
        min(created_at) over() as min_dt
    from
        all_stock_data
),
pre_confirm_split_tb as(
    select
        t1.* except(split_date),
        t2.created_at,
        row_number() over(partition by stock_code,split_date order by created_at) as split_row_num
    from
        securities_report_dev.split_list as t1
    inner join
        date_tb as t2
        on t1.split_date <= t2.created_at and split_date >= min_dt
),
confirm_split_tb as(--split_date以降の最初の日=翌営業日のみにする
    select
        *,
        created_at as split_date
    from
        pre_confirm_split_tb
    where
        split_row_num = 1
),
split_add as(
    select
        t1.*,
        date_diff(t1.created_at,t2.release_date,day) as report_release_past_day,
        case when quarter = 4 then t2.release_date end as q4_release_date,
        t2.* except(stock_code),    
        extract(month from t1.created_at) as month,    
        case when period_month + 1 = 13 then 1 else period_month + 1 end as period_start_month,

        t6.split_rate as real_split_rate,--実際の分割日ベースの分割率 split_stock_amount:今回の分割で増加する株式数
   
        row_number() over(partition by t1.stock_code,t6.split_date order by t1.stock_code) as split_row_num,
        t6.split_date as real_split_date,

    from
        all_stock_data as t1
    left join
         `securities_report_dev.quartely_report_for_learning` as t2
        on t1.stock_code = t2.stock_code and t1.created_at between t2.join_start_date and t2.join_end_date 


    left join
        confirm_split_tb as t6 --stock_split,決算短信,mufgで取得したすべての株式分割日とrate
        on t1.stock_code = t6.stock_code and t1.created_at = t6.split_date

),

refine_split_rate as(
    select
        *  except(q1_split_rate,q2_split_rate,q3_split_rate,q4_split_rate,split_release_date,real_split_date),    
        nullif(ifnull(ml_q2_split_rate,1) * ifnull(ml_q3_split_rate,1) * ifnull(ml_q4_split_rate,1),1) as q1_split_rate,
        nullif(ifnull(ml_q3_split_rate,1) * ifnull(ml_q4_split_rate,1),1) as q2_split_rate,
        nullif(ifnull(ml_q4_split_rate,1),1) as q3_split_rate,
        null as q4_split_rate,
        nullif(ifnull(ml_q1_split_rate,1) * ifnull(ml_q2_split_rate,1) * ifnull(ml_q3_split_rate,1) * ifnull(ml_q4_split_rate,1),1) as all_split_rate,
        last_value(split_release_date ignore nulls) over(partition by stock_code order by release_date) as split_release_date,
        last_value(real_split_date ignore nulls) over(partition by stock_code order by release_date) as real_split_date,
    from
        temp_folder.split_add
),
each_quarter_only_split as(
    select
        * except(q1_split_rate,q2_split_rate,q3_split_rate,q4_split_rate,q1_reward,q2_reward,q3_reward,q4_reward), 
        q1_reward / ifnull(q1_split_rate,1) as q1_reward,
        q2_reward / ifnull(q2_split_rate,1) as q2_reward,
        q3_reward / ifnull(q3_split_rate,1) as q3_reward,
        q4_reward,
        case when release_date = split_release_date then q1_split_rate end as q1_split_rate,
        case when release_date = split_release_date then q2_split_rate end as q2_split_rate,
        case when release_date = split_release_date then q3_split_rate end as q3_split_rate,
        case when release_date = split_release_date then q4_split_rate end as q4_split_rate,
        lag(all_split_rate) over(partition by stock_code,real_split_date order by created_at) as lag_all_split_rate
    from
        refine_split_rate
),
lead_add as(
    select
        * , 
        case when all_split_rate = lag_all_split_rate then null else all_split_rate end as total_split_rate,
    from
        each_quarter_only_split  
),
confirm_total_split_rate as(
  select
      * except(total_split_rate),
      case when split_row_num = 1 and join_start_date != real_split_date then real_split_rate end as stock_amount_split_rate,
      lead(total_split_rate) over(partition by stock_code order by created_at) as total_split_rate
  from
      lead_add
),
cum_tb as(
    select
        *,
        EXP(SUM(LOG(IFNULL(real_split_rate,1))) OVER (
            PARTITION BY stock_code
            ORDER BY created_at desc
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )) AS cum_split_rate, --調整前株価にするための累積値
        EXP(SUM(LOG(IFNULL(stock_amount_split_rate,1))) OVER (
            PARTITION BY stock_code,join_start_date
            ORDER BY created_at 
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )) AS stock_amount_adjust_split_rate, ----決算短信発表後、分割日以降次の決算短信までの除算をQ別に適用するための割合
        EXP(SUM(LOG(IFNULL(total_split_rate,1))) OVER (
            PARTITION BY stock_code
            ORDER BY created_at desc
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )) AS after_split_divide_rate --株式分割から次回決算短信まで配当を割るための割合
    from
        confirm_total_split_rate
),
lead_cum_split_rate as(
    select
        * except(cum_split_rate),
        lead(cum_split_rate,1) over(partition by stock_code order by created_at) as cum_split_rate,    
    from
        cum_tb
),
confirm_split as(
    select
        created_at,
        stock_code,
        round(close * cum_split_rate,2) as before_adjust_close,
        cast(stock_amount * stock_amount_adjust_split_rate as int64) as stock_amount,
        q1_reward / after_split_divide_rate * cum_split_rate as q1_reward,
        q2_reward / after_split_divide_rate * cum_split_rate as q2_reward,
        q3_reward / after_split_divide_rate * cum_split_rate as q3_reward,
        q4_reward / after_split_divide_rate * cum_split_rate as q4_reward,
    from
        lead_cum_split_rate
)
select
    created_at,
    stock_code,
    before_adjust_close,
    stock_amount,
    ifnull(q1_reward,0) + ifnull(q2_reward,0) + ifnull(q3_reward,0) + ifnull(q4_reward,0) as adjust_reward
from
    confirm_split

