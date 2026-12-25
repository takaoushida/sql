create or replace table securities_report_dev.all_others as 
with
all_others as(
    select
        coalesce(t1.stock_code,t2.stock_code) as stock_code,
        coalesce(t1.release_date,t2.release_date) as release_date,
        coalesce(t1.xbrl,t2.pdf) as xbrl,
        coalesce(t1.total_assets,t2.total_asset) as total_assets,
        coalesce(t1.net_assets,t2.net_asset) as net_assets,
        coalesce(t1.stock_amount,t2.stock_amount) as stock_amount,
        coalesce(t1.period,t2.period) as period,
        coalesce(t1.q1_reward,t2.q1_reward) as q1_reward,
        coalesce(t1.q2_reward,t2.q2_reward) as q2_reward,
        coalesce(t1.q3_reward,t2.q3_reward) as q3_reward,
        coalesce(t1.q4_reward,t2.q4_reward) as q4_reward,
        t1.split_data
    from
        `jpx.others_*` as t1
    full outer join
        `jpx.pdf_others_*` as t2
        on t1.xbrl = t2.pdf      
),
refine_others as(
    select
        * except(split_date,split_rate,flg),
        array_agg(struct(split_date,split_rate,flg)) as split_data
    from
        spreadsheet_link.refine_others
    group by 1,2,3,4,5,6,7,8,9,10,11
)
select
    coalesce(t2.stock_code,t1.stock_code) as stock_code,
    coalesce(t2.release_date,t1.release_date) as release_date,
    coalesce(t2.xbrl,t1.xbrl) as xbrl,
    coalesce(t2.total_assets,t1.total_assets) as total_assets,
    coalesce(t2.net_assets,t1.net_assets) as net_assets,
    coalesce(t2.stock_amount,t1.stock_amount) as stock_amount,
    coalesce(t2.period,t1.period) as period,
    coalesce(t2.q1_reward,t1.q1_reward) as q1_reward,
    coalesce(t2.q2_reward,t1.q2_reward) as q2_reward,
    coalesce(t2.q3_reward,t1.q3_reward) as q3_reward,
    coalesce(t2.q4_reward,t1.q4_reward) as q4_reward,
    coalesce(t2.split_data,t1.split_data) as split_data,
from
    all_others as t1
full outer join
    refine_others as t2
    on t1.xbrl = t2.xbrl;

create or replace table securities_report_dev.quartely_report_for_learning as(
with
all_summary as(
    select
        * 
    from
        securities_report_dev.all_summary
),
header_tb as(
    select
        *
    from
        all_summary
    where
        row_number = 1
),
after_tb as(
    select
        *
    from
        all_summary
    where
        row_number = 3
),
before_tb as(
    select
        *
    from
        all_summary
    where
        row_number = 4
),
summary_tb as(
    select
        t1.xbrl,
        case
            when t1.col_2 in ('売上高','売上収益') and t1.col_3 = '営業収益' then t1.col_2 --2897
            when regexp_contains(t1.col_3,r'売上高|売上収益|保険収益|営業収益') then t1.col_3
            else t1.col_2 
        end as earnings_title,--売上高
        case 
            when t1.col_3 = 'コア営業利益' and t1.col_9 = '営業利益' then t1.col_9
            when t1.col_3 in ('コア営業利益','事業利益') and t1.col_4 like '税引前%' then t1.col_3
            when t1.col_4 like '税引前%' and t1.col_3 like '事業利益%' then t1.col_3
            when t1.col_5 like '税引前%' and t1.col_4 like '事業利益%' then t1.col_4
            when t1.col_5 in('営業利益','営業損失','営業活動に係る利益') then t1.col_5
            when t1.col_4 in('営業利益','営業損失','営業活動に係る利益') or t1.col_4 in('収益') then t1.col_4
            when t1.col_3 in('営業利益','営業損失','営業活動に係る利益') then t1.col_3
            when t1.col_2 = '保険収益' or t1.col_3 = '保険収益'  then null --7157,9630(保険業)
            when t1.col_3 = '収益合計(金融費用控除後)' then null --8604(野村)
            when t1.col_3 = 'EBITDA※1' and t1.col_4 = '事業利益※2' then t1.col_4 --3491　※2023年以前
            when t1.col_3 like '調整後営業利益%' and t1.col_4 != '営業利益' then t1.col_3 
            when t1.col_3 in ('経常利益','経常損益') or t1.col_3 like '税引前%' then null
            when regexp_contains(t1.col_3,r'営業利益|営業損失|営業収益') then t1.col_3--Non-GAAP営業利益とか営業損失(-)とか
        end as operating_income_title,--営業利益
        case    
            when t1.col_4 = 'コア四半期利益' and t1.col_10 = '税引前四半期利益' then t1.col_10
            when t1.col_4 = 'コア当期利益' and t1.col_10 = '税引前当期利益' then t1.col_10
            when regexp_contains(t1.col_3,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_3 not like '%利益率' then t1.col_3
            when regexp_contains(t1.col_4,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_4 not like '%利益率' then t1.col_4
            when regexp_contains(t1.col_5,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_5 not like '%利益率' then t1.col_5
            when regexp_contains(t1.col_6,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_6 not like '%利益率' then t1.col_6
            when regexp_contains(t1.col_7,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_7 not like '%利益率' then t1.col_7
            when regexp_contains(t1.col_8,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_8 not like '%利益率' then t1.col_8
            when t1.col_3 = '営業利益' and t1.col_4 in ('中間利益','四半期利益','親会社の所有者に帰属する中間利益','当期利益') then t1.col_4
            when t1.col_4 ='営業利益' and t1.col_5 in ('中間利益','四半期利益','親会社の所有者に帰属する中間利益','当期利益') then t1.col_5
            when t1.col_5 = '親会社の所有者に帰属する中間利益' and t1.col_4 = '中間利益' then t1.col_4
            when t1.col_5 = '親会社の所有者に帰属する四半期利益' and t1.col_4 = '四半期利益' then t1.col_4    
            when t1.col_5 = '親会社の所有者に帰属する当期利益' and t1.col_4 = '当期利益' then t1.col_4   
            when t1.col_6 = '親会社の所有者に帰属する中間利益' and t1.col_5 = '中間利益' then t1.col_5
            when t1.col_6 = '親会社の所有者に帰属する四半期利益' and t1.col_5 = '四半期利益' then t1.col_5    
            when t1.col_6 = '親会社の所有者に帰属する当期利益' and t1.col_5 = '当期利益' then t1.col_5     
            when t1.col_5 = '当社株主に帰属する帰属する中間利益' and t1.col_4 = '中間利益' then t1.col_4
            when t1.col_5 = '当社株主に帰属する帰属する四半期利益' and t1.col_4 = '四半期利益' then t1.col_4    
            when t1.col_5 = '当社株主に帰属する帰属する当期利益' and t1.col_4 = '当期利益' then t1.col_4   
            when t1.col_6 = '当社株主に帰属する帰属する中間利益' and t1.col_5 = '中間利益' then t1.col_5
            when t1.col_6 = '当社株主に帰属する帰属する四半期利益' and t1.col_5 = '四半期利益' then t1.col_5    
            when t1.col_6 = '当社株主に帰属する帰属する当期利益' and t1.col_5 = '当期利益' then t1.col_5  
        end as ordinaly_profit_title,--経常利益
        case
            when t1.col_5 = '親会社の所有者に帰属する中間利益' and t1.col_6 = '親会社の所有者に帰属する中間利益' then t1.col_6 --ブリジストン(5108),継続事業のテーブルの下に非継続事業を含む、で同じ項目から始まる
            when t1.col_5 = '親会社の所有者に帰属する四半期利益' and t1.col_6 = '親会社の所有者に帰属する四半期利益' then t1.col_6
            when t1.col_5 = '親会社の所有者に帰属する当期利益' and t1.col_6 = '親会社の所有者に帰属する当期利益' then t1.col_6
            when regexp_contains(t1.col_5,r'親会社の所有者に帰属するコア') and regexp_contains(t1.col_12,r'親会社の所有者に帰属する') then t1.col_12
            when regexp_contains(t1.col_4,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_4,r'1株当たり|Non-GAAP|調整後|利益率') then t1.col_4
            when regexp_contains(t1.col_5,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_5,r'1株当たり|Non-GAAP|調整後|利益率') then t1.col_5
            when regexp_contains(t1.col_6,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_6,r'1株当たり|Non-GAAP|調整後|利益率') then t1.col_6
            when regexp_contains(t1.col_7,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_7,r'1株当たり|Non-GAAP|調整後|利益率') then t1.col_7
            when regexp_contains(t1.col_8,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_8,r'1株当たり|Non-GAAP|調整後|利益率') then t1.col_8
            when t1.col_4 = 'Non-GAAP経常利益' and t1.col_5 = 'Non-GAAP親会社株主に帰属する四半期純利益' then t1.col_5
            when t1.col_3 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_4,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t1.col_4
            when t1.col_4 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_5,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t1.col_5
            when t1.col_5 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_6,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t1.col_6
            when t1.col_6 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_7,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t1.col_7
        end as net_income_title,--純利益
        case
            when t1.col_2 in ('売上高','売上収益') and t1.col_3 = '営業収益' then t2.col_2 --2897
            when regexp_contains(t1.col_3,r'売上高|売上収益|保険収益|営業収益') then t2.col_3
            else t2.col_2 
        end as earnings,--売上高
        case 
            when t1.col_3 = 'コア営業利益' and t1.col_9 = '営業利益' then t2.col_9
            when t1.col_3 in ('コア営業利益','事業利益') and t1.col_4 like '税引前%' then t2.col_3
            when t1.col_4 like '税引前%' and t1.col_3 like '事業利益%' then t2.col_3
            when t1.col_5 like '税引前%' and t1.col_4 like '事業利益%' then t2.col_4
            when t1.col_5 in('営業利益','営業損失','営業活動に係る利益') then t2.col_5
            when t1.col_4 in('営業利益','営業損失','営業活動に係る利益') or t1.col_4 in('収益') then t2.col_4
            when t1.col_3 in('営業利益','営業損失','営業活動に係る利益') then t2.col_3
            when t1.col_2 = '保険収益' or t1.col_3 = '保険収益'  then null --7157,9630(保険業)
            when t1.col_3 = '収益合計(金融費用控除後)' then null --8604(野村)
            when t1.col_3 = 'EBITDA※1' and t1.col_4 = '事業利益※2' then t2.col_4 --3491　※2023年以前
            when t1.col_3 like '調整後営業利益%' and t1.col_4 != '営業利益' then t2.col_3 
            when t1.col_3 in ('経常利益','経常損益') or t1.col_3 like '税引前%' then null
            when regexp_contains(t1.col_3,r'営業利益|営業損失|営業収益') then t2.col_3--Non-GAAP営業利益とか営業損失(-)とか
        end as operating_income,--営業利益
        case    
            when t1.col_4 = 'コア四半期利益' and t1.col_10 = '税引前四半期利益' then t2.col_10
            when t1.col_4 = 'コア当期利益' and t1.col_10 = '税引前当期利益' then t2.col_10
            when regexp_contains(t1.col_3,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_3 not like '%利益率' then t2.col_3
            when regexp_contains(t1.col_4,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_4 not like '%利益率' then t2.col_4
            when regexp_contains(t1.col_5,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_5 not like '%利益率' then t2.col_5
            when regexp_contains(t1.col_6,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_6 not like '%利益率' then t2.col_6
            when regexp_contains(t1.col_7,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_7 not like '%利益率' then t2.col_7
            when regexp_contains(t1.col_8,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_8 not like '%利益率' then t2.col_8
            when t1.col_3 = '営業利益' and t1.col_4 in ('中間利益','四半期利益','親会社の所有者に帰属する中間利益','当期利益') then t2.col_4
            when t1.col_4 ='営業利益' and t1.col_5 in ('中間利益','四半期利益','親会社の所有者に帰属する中間利益','当期利益') then t2.col_5
            when t1.col_5 = '親会社の所有者に帰属する中間利益' and t1.col_4 = '中間利益' then t2.col_4
            when t1.col_5 = '親会社の所有者に帰属する四半期利益' and t1.col_4 = '四半期利益' then t2.col_4    
            when t1.col_5 = '親会社の所有者に帰属する当期利益' and t1.col_4 = '当期利益' then t2.col_4   
            when t1.col_6 = '親会社の所有者に帰属する中間利益' and t1.col_5 = '中間利益' then t2.col_5
            when t1.col_6 = '親会社の所有者に帰属する四半期利益' and t1.col_5 = '四半期利益' then t2.col_5    
            when t1.col_6 = '親会社の所有者に帰属する当期利益' and t1.col_5 = '当期利益' then t2.col_5     
            when t1.col_5 = '当社株主に帰属する帰属する中間利益' and t1.col_4 = '中間利益' then t2.col_4
            when t1.col_5 = '当社株主に帰属する帰属する四半期利益' and t1.col_4 = '四半期利益' then t2.col_4    
            when t1.col_5 = '当社株主に帰属する帰属する当期利益' and t1.col_4 = '当期利益' then t2.col_4   
            when t1.col_6 = '当社株主に帰属する帰属する中間利益' and t1.col_5 = '中間利益' then t2.col_5
            when t1.col_6 = '当社株主に帰属する帰属する四半期利益' and t1.col_5 = '四半期利益' then t2.col_5    
            when t1.col_6 = '当社株主に帰属する帰属する当期利益' and t1.col_5 = '当期利益' then t2.col_5  
        end as ordinaly_profit,--経常利益
        case
            when t1.col_5 = '親会社の所有者に帰属する中間利益' and t1.col_6 = '親会社の所有者に帰属する中間利益' then t2.col_6 --ブリジストン(5108),継続事業のテーブルの下に非継続事業を含む、で同じ項目から始まる
            when t1.col_5 = '親会社の所有者に帰属する四半期利益' and t1.col_6 = '親会社の所有者に帰属する四半期利益' then t2.col_6
            when t1.col_5 = '親会社の所有者に帰属する当期利益' and t1.col_6 = '親会社の所有者に帰属する当期利益' then t2.col_6
            when regexp_contains(t1.col_5,r'親会社の所有者に帰属するコア') and regexp_contains(t1.col_12,r'親会社の所有者に帰属する') then t2.col_12
            when regexp_contains(t1.col_4,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_4,r'1株当たり|Non-GAAP|調整後|利益率') then t2.col_4
            when regexp_contains(t1.col_5,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_5,r'1株当たり|Non-GAAP|調整後|利益率') then t2.col_5
            when regexp_contains(t1.col_6,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_6,r'1株当たり|Non-GAAP|調整後|利益率') then t2.col_6
            when regexp_contains(t1.col_7,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_7,r'1株当たり|Non-GAAP|調整後|利益率') then t2.col_7
            when regexp_contains(t1.col_8,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_8,r'1株当たり|Non-GAAP|調整後|利益率') then t2.col_8
            when t1.col_4 = 'Non-GAAP経常利益' and t1.col_5 = 'Non-GAAP親会社株主に帰属する四半期純利益' then t2.col_5
            when t1.col_3 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_4,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t2.col_4
            when t1.col_4 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_5,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t2.col_5
            when t1.col_5 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_6,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t2.col_6
            when t1.col_6 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_7,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t2.col_7
        end as net_income,--純利益
        case
            when t1.col_2 in ('売上高','売上収益') and t1.col_3 = '営業収益' then t3.col_2 --2897
            when regexp_contains(t1.col_3,r'売上高|売上収益|保険収益|営業収益') then t3.col_3
            else t3.col_2 
        end as before_earnings,--売上高
        case 
            when t1.col_3 = 'コア営業利益' and t1.col_9 = '営業利益' then t3.col_9
            when t1.col_3 in ('コア営業利益','事業利益') and t1.col_4 like '税引前%' then t3.col_3
            when t1.col_4 like '税引前%' and t1.col_3 like '事業利益%' then t3.col_3
            when t1.col_5 like '税引前%' and t1.col_4 like '事業利益%' then t3.col_4
            when t1.col_5 in('営業利益','営業損失','営業活動に係る利益') then t3.col_5
            when t1.col_4 in('営業利益','営業損失','営業活動に係る利益') or t1.col_4 in('収益') then t3.col_4
            when t1.col_3 in('営業利益','営業損失','営業活動に係る利益') then t3.col_3
            when t1.col_2 = '保険収益' or t1.col_3 = '保険収益'  then null --7157,9630(保険業)
            when t1.col_3 = '収益合計(金融費用控除後)' then null --8604(野村)
            when t1.col_3 = 'EBITDA※1' and t1.col_4 = '事業利益※2' then t3.col_4 --3491　※2023年以前
            when t1.col_3 like '調整後営業利益%' and t1.col_4 != '営業利益' then t3.col_3 
            when t1.col_3 in ('経常利益','経常損益') or t1.col_3 like '税引前%' then null
            when regexp_contains(t1.col_3,r'営業利益|営業損失|営業収益') then t3.col_3--Non-GAAP営業利益とか営業損失(-)とか
        end as before_operating_income,--営業利益
        case    
            when t1.col_4 = 'コア四半期利益' and t1.col_10 = '税引前四半期利益' then t3.col_10
            when t1.col_4 = 'コア当期利益' and t1.col_10 = '税引前当期利益' then t3.col_10
            when regexp_contains(t1.col_3,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_3 not like '%利益率' then t3.col_3
            when regexp_contains(t1.col_4,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_4 not like '%利益率' then t3.col_4
            when regexp_contains(t1.col_5,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_5 not like '%利益率' then t3.col_5
            when regexp_contains(t1.col_6,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_6 not like '%利益率' then t3.col_6
            when regexp_contains(t1.col_7,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_7 not like '%利益率' then t3.col_7
            when regexp_contains(t1.col_8,r'税引前|税金等調整前|経常利益|経常損失|経常損益|法人税等') and t1.col_8 not like '%利益率' then t3.col_8
            when t1.col_3 = '営業利益' and t1.col_4 in ('中間利益','四半期利益','親会社の所有者に帰属する中間利益','当期利益') then t3.col_4
            when t1.col_4 ='営業利益' and t1.col_5 in ('中間利益','四半期利益','親会社の所有者に帰属する中間利益','当期利益') then t3.col_5
            when t1.col_5 = '親会社の所有者に帰属する中間利益' and t1.col_4 = '中間利益' then t3.col_4
            when t1.col_5 = '親会社の所有者に帰属する四半期利益' and t1.col_4 = '四半期利益' then t3.col_4    
            when t1.col_5 = '親会社の所有者に帰属する当期利益' and t1.col_4 = '当期利益' then t3.col_4   
            when t1.col_6 = '親会社の所有者に帰属する中間利益' and t1.col_5 = '中間利益' then t3.col_5
            when t1.col_6 = '親会社の所有者に帰属する四半期利益' and t1.col_5 = '四半期利益' then t3.col_5    
            when t1.col_6 = '親会社の所有者に帰属する当期利益' and t1.col_5 = '当期利益' then t3.col_5     
            when t1.col_5 = '当社株主に帰属する帰属する中間利益' and t1.col_4 = '中間利益' then t3.col_4
            when t1.col_5 = '当社株主に帰属する帰属する四半期利益' and t1.col_4 = '四半期利益' then t3.col_4    
            when t1.col_5 = '当社株主に帰属する帰属する当期利益' and t1.col_4 = '当期利益' then t3.col_4   
            when t1.col_6 = '当社株主に帰属する帰属する中間利益' and t1.col_5 = '中間利益' then t3.col_5
            when t1.col_6 = '当社株主に帰属する帰属する四半期利益' and t1.col_5 = '四半期利益' then t3.col_5    
            when t1.col_6 = '当社株主に帰属する帰属する当期利益' and t1.col_5 = '当期利益' then t3.col_5  
        end as before_ordinaly_profit,--経常利益
        case
            when t1.col_5 = '親会社の所有者に帰属する中間利益' and t1.col_6 = '親会社の所有者に帰属する中間利益' then t3.col_6 --ブリジストン(5108),継続事業のテーブルの下に非継続事業を含む、で同じ項目から始まる
            when t1.col_5 = '親会社の所有者に帰属する四半期利益' and t1.col_6 = '親会社の所有者に帰属する四半期利益' then t3.col_6
            when t1.col_5 = '親会社の所有者に帰属する当期利益' and t1.col_6 = '親会社の所有者に帰属する当期利益' then t3.col_6
            when regexp_contains(t1.col_5,r'親会社の所有者に帰属するコア') and regexp_contains(t1.col_12,r'親会社の所有者に帰属する') then t3.col_12
            when regexp_contains(t1.col_4,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_4,r'1株当たり|Non-GAAP|調整後|利益率') then t3.col_4
            when regexp_contains(t1.col_5,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_5,r'1株当たり|Non-GAAP|調整後|利益率') then t3.col_5
            when regexp_contains(t1.col_6,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_6,r'1株当たり|Non-GAAP|調整後|利益率') then t3.col_6
            when regexp_contains(t1.col_7,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_7,r'1株当たり|Non-GAAP|調整後|利益率') then t3.col_7
            when regexp_contains(t1.col_8,r'親会社の所有者に帰属する|親会社の所有に帰属する|当社株主に帰属する|当期株主に帰属する|親会社株主に帰属する|当社に帰属する') and not regexp_contains(t1.col_8,r'1株当たり|Non-GAAP|調整後|利益率') then t3.col_8
            when t1.col_4 = 'Non-GAAP経常利益' and t1.col_5 = 'Non-GAAP親会社株主に帰属する四半期純利益' then t3.col_5
            when t1.col_3 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_4,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t3.col_4
            when t1.col_4 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_5,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t3.col_5
            when t1.col_5 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_6,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t3.col_6
            when t1.col_6 in('経常利益','経常損失','経常損益') and regexp_contains(t1.col_7,r'中間純利益|四半期純利益|当期純利益|中間純損失|四半期純損失|当期純損失|中間純損益|四半期純損益|当期純損益') then t3.col_7
        end as before_net_income,--純利益
    from
        header_tb as t1
    left join
        after_tb as t2
        on t1.xbrl = t2.xbrl
    left join
        before_tb as t3
        on t1.xbrl = t3.xbrl
),
others_raw_tb as(--株式分割のパートで再度参照するのでサブクエリ化しておく
    select * from securities_report_dev.all_others
),
base as(--beforeを掲載していない企業がある,
    select
        t1.* ,
        t2.* except(xbrl,earnings,operating_income,ordinaly_profit,net_income,before_earnings,before_operating_income,before_ordinaly_profit,before_net_income),
        cast(replace(replace(replace(earnings,',',''),'(※)',''),'百万円','') as float64) as earnings,
        cast(replace(replace(replace(operating_income,',',''),'(※)',''),'百万円','') as float64) as operating_income,
        cast(replace(replace(replace(ordinaly_profit,',',''),'(※)',''),'百万円','') as float64) as ordinaly_profit,
        cast(replace(replace(replace(net_income,',',''),'(※)',''),'百万円','') as float64) as net_income,
        cast(replace(replace(replace(before_earnings,',',''),'(※)',''),'百万円','') as float64) as before_earnings,
        cast(replace(replace(replace(before_operating_income,',',''),'(※)',''),'百万円','') as float64) as before_operating_income,
        cast(replace(replace(replace(before_ordinaly_profit,',',''),'(※)',''),'百万円','') as float64) as before_ordinaly_profit,
        cast(replace(replace(replace(before_net_income,',',''),'(※)',''),'百万円','') as float64) as before_net_income,
       t3.* except(xbrl,split_data,period,stock_code,release_date),
        row_number() over(partition by t1.stock_code,t1.period,t1.quarter order by t1.release_date desc,t1.refine_flg desc,t1.refine_flg2) as row_number,
        period_start_date as q1_start_date,
        date_add(period_start_date,interval +3 month) as q2_start_date,
        date_add(period_start_date,interval +6 month) as q3_start_date,
        date_add(period_start_date,interval +9 month) as q4_start_date,
        date_add(date_add(period_start_date,interval +3  month),interval -1 day) as q1_end_date,
        date_add(date_add(period_start_date,interval +6  month),interval -1 day) as q2_end_date,
        date_add(date_add(period_start_date,interval +9  month),interval -1 day) as q3_end_date,
        date_add(date_add(period_start_date,interval +12 month),interval -1 day) as q4_end_date,
    from
        securities_report_dev.refine_report_master as t1
    left join
        summary_tb as t2
        on t1.xbrl = t2.xbrl
    left join
        others_raw_tb as t3 --unnestしてからだと行が増幅するためネストを解く前に結合
        on t1.xbrl = t3.xbrl
),
final_data as(--最終的なperiod,quarterの値のみにする
    select
        * 
    from
        base
    where
        row_number = 1
),
before_value as(--beforeがない場合前期の値をbeforeとして取得
    select 
        t1.* except(inpage_title,before_earnings,before_operating_income,before_ordinaly_profit,before_net_income),
        coalesce(t1.before_earnings,t2.earnings) as before_earnings,
        coalesce(t1.before_operating_income,t2.operating_income) as before_operating_income,
        coalesce(t1.before_ordinaly_profit,t2.ordinaly_profit) as before_ordinaly_profit,
        coalesce(t1.before_net_income,t2.net_income) as before_net_income, 
        date_add(date_add(t1.period_start_date,interval +1 year),interval -1 day) as fy_end,
    from 
        base as t1
    left join
        final_data as t2
        on t1.stock_code = t2.stock_code and t1.period -1 = t2.period and t1.quarter = t2.quarter
),
--ここの結合から見直す、そもそもxbrlの時点で認識してるか否かを考えないとだめ
others_split as(
    select
        xbrl,
        release_date,
        split_date,
        split_rate,
    from
        others_raw_tb 
    left join
        unnest(split_data)
    where
        split_date is not null
),
split_joint as(--この段階では同一quarterに2回株式分割している銘柄が存在,銘柄ごとのsplit_date数分行は増殖する
    select
        t1.* except(row_number),        
        array(select t2.split_date from others_split as t2 where t1.xbrl = t2.xbrl and t2.split_date between t1.q1_start_date and t1.q1_end_date) as q1_split_dates,
        array(select t2.split_date from others_split as t2 where t1.xbrl = t2.xbrl and t2.split_date between t1.q2_start_date and t1.q2_end_date) as q2_split_dates,
        array(select t2.split_date from others_split as t2 where t1.xbrl = t2.xbrl and t2.split_date between t1.q3_start_date and t1.q3_end_date) as q3_split_dates,
        array(select t2.split_date from others_split as t2 where t1.xbrl = t2.xbrl and t2.split_date between t1.q4_start_date and t1.q4_end_date) as q4_split_dates,
        array(select t2.split_rate from others_split as t2 where t1.xbrl = t2.xbrl and t2.split_date between t1.q1_start_date and t1.q1_end_date) as q1_split_rates,
        array(select t2.split_rate from others_split as t2 where t1.xbrl = t2.xbrl and t2.split_date between t1.q2_start_date and t1.q2_end_date) as q2_split_rates,
        array(select t2.split_rate from others_split as t2 where t1.xbrl = t2.xbrl and t2.split_date between t1.q3_start_date and t1.q3_end_date) as q3_split_rates,
        array(select t2.split_rate from others_split as t2 where t1.xbrl = t2.xbrl and t2.split_date between t1.q4_start_date and t1.q4_end_date) as q4_split_rates,
    from
        before_value as t1
),
parse_tb as(
    select
        * except(q1_split_dates,q2_split_dates,q3_split_dates,q4_split_dates,q1_split_rates,q2_split_rates,q3_split_rates,q4_split_rates)
    from
        split_joint
    left join   
        unnest(q1_split_dates) as q1_split_date
    left join   
        unnest(q2_split_dates) as q2_split_date
    left join   
        unnest(q3_split_dates) as q3_split_date
    left join   
        unnest(q4_split_dates) as q4_split_date    
    left join   
        unnest(q1_split_rates) as q1_split_rate
    left join   
        unnest(q2_split_rates) as q2_split_rate
    left join   
        unnest(q3_split_rates) as q3_split_rate
    left join   
        unnest(q4_split_rates) as q4_split_rate
),
sum_len as(
    select 
        * except(q1_split_rate,q2_split_rate,q3_split_rate,q4_split_rate,q1_split_date,q2_split_date,q3_split_date,q4_split_date),
        EXP(SUM(LN(q1_split_rate))) as q1_split_rate, --行の掛け算
        EXP(SUM(LN(q2_split_rate))) as q2_split_rate,
        EXP(SUM(LN(q3_split_rate))) as q3_split_rate,
        EXP(SUM(LN(q4_split_rate))) as q4_split_rate,
    from
        parse_tb
    group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44
),
lead_add as(    
    select
        *,
        lead(q1_split_rate,1) over(partition by stock_code order by release_date) as lead_q1,
        lead(q2_split_rate,1) over(partition by stock_code order by release_date) as lead_q2,
        lead(q3_split_rate,1) over(partition by stock_code order by release_date) as lead_q3,
        lead(q4_split_rate,1) over(partition by stock_code order by release_date) as lead_q4
    from
        sum_len
),
latest_split as(
    select
        * except(lead_q1,lead_q2,lead_q3,lead_q4),
        case when q1_split_rate = lead_q1 then null else q1_split_rate end as latest_q1_split_rate,
        case when q2_split_rate = lead_q2 then null else q2_split_rate end as latest_q2_split_rate,
        case when q3_split_rate = lead_q3 then null else q3_split_rate end as latest_q3_split_rate,
        case when q4_split_rate = lead_q4 then null else q4_split_rate end as latest_q4_split_rate,
    from
        lead_add
),
quarter_split as(
    select
        * except(latest_q1_split_rate,latest_q2_split_rate,latest_q3_split_rate,latest_q4_split_rate),
        nullif(ifnull(latest_q1_split_rate,1) * ifnull(latest_q2_split_rate,1) * ifnull(latest_q3_split_rate,1) * ifnull(latest_q4_split_rate,1),1) as quarter_split_rate,
        case when q1_reward > 0 then 1 else 0 end as q1_cnt,
        case when q2_reward > 0 then 1 else 0 end as q2_cnt,
        case when q3_reward > 0 then 1 else 0 end as q3_cnt,
        case when q4_reward > 0 then 1 else 0 end as q4_cnt,

    from
        latest_split
),
refine_split_rate as(
    select
        * except(q1_split_rate,q2_split_rate,q3_split_rate,q4_split_rate),
        q1_split_rate,
        q1_split_rate as ml_q1_split_rate,
        q2_split_rate as ml_q2_split_rate,
        q3_split_rate as ml_q3_split_rate,
        q4_split_rate as ml_q4_split_rate,
        nullif(ifnull(q1_split_rate,1) * ifnull(q2_split_rate,1),1) as q2_split_rate,
        nullif(ifnull(q1_split_rate,1) * ifnull(q2_split_rate,1) * ifnull(q3_split_rate,1),1) as q3_split_rate,
        nullif(ifnull(q1_split_rate,1) * ifnull(q2_split_rate,1) * ifnull(q3_split_rate,1) * ifnull(q4_split_rate,1),1) as q4_split_rate,
        q1_cnt + q2_cnt + q3_cnt + q4_cnt as reward_cnt,
        max(quarter_split_rate) over(partition by stock_code,period) as year_running_split_rate,
    from
        quarter_split
),
restore_reward as(
    select
        *,
        q1_reward * ifnull(q1_split_rate,1) as refine_q1_reward,--単年で分割時除算されていない、cum_split_rateで除算して累計除算する元となる配当
        q2_reward * ifnull(q2_split_rate,1) as refine_q2_reward,--単年で分割時除算されていない、cum_split_rateで除算して累計除算する元となる配当
        q3_reward * ifnull(q3_split_rate,1) as refine_q3_reward,--単年で分割時除算されていない、cum_split_rateで除算して累計除算する元となる配当
        q4_reward * ifnull(q4_split_rate,1) as refine_q4_reward,--単年で分割時除算されていない、cum_split_rateで除算して累計除算する元となる配当
        q1_reward * ifnull(q1_split_rate,1) / ifnull(q4_split_rate,1) as restore_q1_reward,--単年で分割時除算した配当,stock_amountと連動し、biでは配当性向を出すのに使う,ml_baseではyear_running_split_rateとcum_split_rateでadjust_rewardを生成
        q2_reward * ifnull(q2_split_rate,1) / ifnull(q4_split_rate,1) as restore_q2_reward,--単年で分割時除算した配当,stock_amountと連動し、biでは配当性向を出すのに使う,ml_baseではyear_running_split_rateとcum_split_rateでadjust_rewardを生成
        q3_reward * ifnull(q3_split_rate,1) / ifnull(q4_split_rate,1) as restore_q3_reward,--単年で分割時除算した配当,stock_amountと連動し、biでは配当性向を出すのに使う,ml_baseではyear_running_split_rateとcum_split_rateでadjust_rewardを生成
        q4_reward * ifnull(q4_split_rate,1) / ifnull(q4_split_rate,1) as restore_q4_reward,--単年で分割時除算した配当,stock_amountと連動し、biでは配当性向を出すのに使う,ml_baseではyear_running_split_rateとcum_split_rateでadjust_rewardを生成
        q4_split_rate as period_running_split_rate, 
    from
      refine_split_rate
)
select
    release_date,
    stock_code,
    xbrl,--確認用
    join_start_date,
    join_end_date,
    period_start_date,
    period_end_date,
    quarter_start_date,
    quarter_end_date,
    period,
    quarter,
    period_month,
    refine_flg,
    refine_flg2,
    change_flg,
    earnings,
    operating_income,
    ordinaly_profit,
    net_income,
    before_earnings,
    before_operating_income,
    before_ordinaly_profit,
    before_net_income,
    total_assets,
    net_assets,
    stock_amount,
    reward_cnt,
    q1_reward,
    q2_reward,
    q3_reward,
    q4_reward,
    q1_split_rate,
    q2_split_rate,
    q3_split_rate,
    q4_split_rate, 
    refine_q1_reward,
    refine_q2_reward,
    refine_q3_reward,
    refine_q4_reward,
    ml_q1_split_rate,
    ml_q2_split_rate,
    ml_q3_split_rate,
    ml_q4_split_rate,
    ifnull(refine_q1_reward,0) + ifnull(refine_q2_reward,0) + ifnull(refine_q3_reward,0) + ifnull(refine_q4_reward,0) as refine_stock_reward,
    ifnull(restore_q1_reward,0) + ifnull(restore_q2_reward,0) + ifnull(restore_q3_reward,0) + ifnull(restore_q4_reward,0) as restore_stock_reward,
    quarter_split_rate as split_rate, 
    year_running_split_rate
from
    restore_reward

)

