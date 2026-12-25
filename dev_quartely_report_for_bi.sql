create or replace table securities_report_dev.quartely_report_for_bi 
partition by release_date
cluster by stock_code 
as(
with
num_add as(--修正を含め四半期ごとの最終行を取得
    select
        *,
        max(quarter_end_date) over(partition by stock_code) as max_quarter_end_date,
        row_number() over(partition by stock_code,period,quarter order by release_date desc,refine_flg desc,refine_flg2 desc) as row_number
    from
        securities_report_dev.quartely_report_for_learning
),
final_data as(--最終的なperiod,quarterの値のみにする
    select
        *,
    from
        num_add
    where
        row_number = 1 
),
lead_add as(--同年の分割は重複して分割率が掲載されてしまうのでそれを消すためにleadをつける,当該年の分割による調整は当該Q前まで割る
    select
        *,
        lead(split_rate) over(partition by stock_code,period order by quarter) as split_rate_lead,
    from
        final_data
),
unique_rates as(--leadと同じ値なら削除することで一回しか掲載されないようになる
    select
        * except(split_rate,split_rate_lead),
        case when split_rate = split_rate_lead then null else split_rate end as split_rate,
        split_rate as origin_split_rate
    from
        lead_add
),
daily_change as(--逆累積の準備
    select
        stock_code,
        period,
        EXP(SUM(LN(split_rate))) AS exp_total_rate,
    from
        unique_rates
    group by 1,2
),
exp_aggre as(
    select
        *,
        EXP(SUM(LOG(IFNULL(exp_total_rate,1))) OVER (
            PARTITION BY stock_code
            ORDER BY period desc
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )) AS cum_split_rate, --利回りを調整後利回りにするための累積値
    from
        daily_change
),
cum_split_add as(--逆累積にし、当時の1株が今の何株になるかを集計,
    select
        t1.*,
        t2.cum_split_rate
    from
        unique_rates as t1
    left join
        exp_aggre as t2
        on t1.stock_code = t2.stock_code and t1.period = t2.period 
),
adjust_reward_aggre as(--この時点では最後の決算短信より後の株式分割は適用されていない
    select
        *,
        refine_stock_reward / cum_split_rate as adjust_reward,--biで表示するための調整後配当
    from
        cum_split_add
),
lag_add as(--lagを付与しつつ調整後配当を取得,
    select
        *,
        --前年比用
        lag(earnings,1) over(partition by stock_code,period order by quarter) as lag_earnings,
        lag(operating_income,1) over(partition by stock_code,period order by quarter) as lag_operating_income,
        lag(ordinaly_profit,1) over(partition by stock_code,period order by quarter) as lag_ordinaly_profit,
        lag(net_income,1) over(partition by stock_code,period order by quarter) as lag_net_income,
        lag(before_earnings,1) over(partition by stock_code,period order by quarter) as lag_before_earnings,
        lag(before_operating_income,1) over(partition by stock_code,period order by quarter) as lag_before_operating_income,
        lag(before_ordinaly_profit,1) over(partition by stock_code,period order by quarter) as lag_before_ordinaly_profit,
        lag(before_net_income,1) over(partition by stock_code,period order by quarter) as lag_before_net_income,
    from
        adjust_reward_aggre
),
quarter_value as(
    select
        *,
        case 
            when quarter = 1 then earnings
            else earnings - lag_earnings
        end as quarter_earnings,
        case 
            when quarter = 1 then operating_income
            else operating_income - lag_operating_income
        end as quarter_operating_income,
        case 
            when quarter = 1 then ordinaly_profit
            else ordinaly_profit - lag_ordinaly_profit
        end as quarter_ordinaly_profit,
        case 
            when quarter = 1 then net_income
            else net_income - lag_net_income
        end as quarter_net_income,
        case 
            when quarter = 1 then before_earnings
            else before_earnings - lag_before_earnings
        end as quarter_before_earnings,
        case 
            when quarter = 1 then before_operating_income
            else before_operating_income - lag_before_operating_income
        end as quarter_before_operating_income,
        case 
            when quarter = 1 then before_ordinaly_profit
            else before_ordinaly_profit - lag_before_ordinaly_profit
        end as quarter_before_ordinaly_profit,
        case 
            when quarter = 1 then before_net_income
            else before_net_income - lag_before_net_income
        end as quarter_before_net_income
    from
        lag_add
),
running_net_income_add as(
    select
        *,
        sum(quarter_net_income) over(partition by stock_code order by release_date rows between 3 preceding and current row) as running_net_income
    from
        quarter_value
)
select
    release_date,
    xbrl,
    stock_code,
    period,
    quarter,
    total_assets,--総資産
    net_assets,--純資産
    stock_amount,--発行済株式数
    split_rate,
    cum_split_rate,--調整後配当確認用
--    refine_stock_reward,
--    restore_stock_reward,
    adjust_reward,--累計除算された配当,biで表示用
    earnings,--売上(累積)
    operating_income,--営業利益(累積)
    ordinaly_profit,--経常利益(累積)
    net_income,--純利益(累積)
    quarter_earnings,--売上(四半期)
    quarter_operating_income,--営業利益(四半期)
    quarter_ordinaly_profit,--経常利益(四半期)
    quarter_net_income,--純利益(四半期)
    (earnings - before_earnings)/ nullif(abs(before_earnings),0) as earnings_rate,--前年同期比売上(累積)
    (operating_income - before_operating_income)/ nullif(abs(before_operating_income),0) as operating_income_rate,--前年同期比営業利益(累積)
    (ordinaly_profit - before_ordinaly_profit) / nullif(abs(before_ordinaly_profit),0) as ordinaly_profit_rate,--前年同期比常利益(累積)
    (net_income - before_net_income) / nullif(abs(before_net_income),0) as net_income_rate,--前年同期比純利益(累積)
    (quarter_earnings - quarter_before_earnings) / nullif(abs(quarter_before_earnings),0) as quarter_earnings_rate,--前年同期比売上(四半期)
    (quarter_operating_income - quarter_before_operating_income) / nullif(abs(quarter_before_operating_income),0) as quarter_operating_income_rate,--前年同期比営業利益(四半期)
    (quarter_ordinaly_profit - quarter_before_ordinaly_profit) / nullif(abs(quarter_before_ordinaly_profit),0) as quarter_ordinaly_profit_rate,--前年同期比常利益(四半期)
    (quarter_net_income - quarter_before_net_income) / nullif(abs(quarter_before_net_income),0) as quarter_net_income_rate,--前年同期比純利益(四半期)
    quarter_net_income * 4 / nullif(total_assets,0) as roa,--ROA(総資産利益率)
    quarter_net_income * 4 / nullif(net_assets,0) as roe, --ROE(自己資本利益率)
    net_assets / nullif(total_assets,0) as equity_ratio,--自己資本比率
    (restore_stock_reward * stock_amount) / nullif(running_net_income*1000000,0) as reward_payout_ratio,--配当性向　※4Qじゃないとちゃんとした値にはならない,直近4Q分の純利益合計を分母としている
    (coalesce(restore_stock_reward) * stock_amount) / nullif(running_net_income*1000000,0)   as refine_reward_payout_ratio,--調整後配当性向
    count(case when net_income < 0 then stock_code end) over(partition by stock_code order by period,quarter rows between 12 preceding and current row) as year3_red_count,
from
    running_net_income_add
)


