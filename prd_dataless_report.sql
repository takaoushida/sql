/*
これで検出される場合、xbrl,pdfどちらからもデータを取得できていない。
その場合refine_masterに記入したうえで手入力する
*/
with
stock_codes as(--プロマーケットなどのデータも入っているので'グロース','スタンダード','プライム'に限定
    select code as stock_code from `stock_data_mst.stock_data_mst_tokyo_01` union distinct
    select stock_code from `stock_data_mst.delisting_20*` where stock_code != 'None' and omit_flg is not null union distinct
    select stock_code from `stock_data_mst.delisting_reason*` where market_category in('グロース','スタンダード','プライム')    
),
get_summary_sql as(--get_summaryでループ処理に回すsqlの部分
    select 
        * 
    from 
        `jpx.total_master_*`
    where 
        coalesce(xbrl,pdf) is not null --xbrlがあるのは確実に決算短信
        and regexp_contains(description,r"決算|四半期|短信")  --決算短信のキーワードを含みxbrlがない行のうち以下を兼ねる
        and not regexp_contains(
                description,
                r"業績予想|概要|data|DATA|Data|ＤＡＴＡ|fact|FACT|Fact|book|BOOK|Book|ＢＯＯＫ|sheet|SHEET|Sheet|file|FILE|File|Conference|Presentation|FAQ|ＦＡＱ|Q&A|Ｑ＆Ａ|IR|Rolling |Plan|回答|ハイライト|ビジョン|ファクトシート|質疑|応答|ブック|自己資本|比率|公表|ガイド|プレス|補足|概況|関係|発表|成長戦略|進捗報告|カンファレンス|プレゼン|見通し|詳細版|レポート|ファクトブック|経営計画|差異|参考|質問|速報|成績|実績|展開|内容|見解|リリース|アップデート|計画|製品|開発|事業|補 足|従来|資金調達|動画|子会社|コーポレート|役員|実現|方針|データシート|高い関心|推移表|フォーキャスト|報告会|記者会見|取り組み|REIT|ＲＥＩＴ|のポイント|計上|株式会社|保険金等|対応状況|\(連結\)\(|銀行分|知らせ|SUMMARY|QA|修正"
            )
        --ETLで除外していたキーワード
        and not regexp_contains(description,r'資料|訂正|変更|再登録|追加|超えること|差替|キャッシュ・フロー計算書|DATABOOK|Q&A|PDF|について|お知らせ|サマリー|高い関心|データ集|推移表|~|FAQ|記者会見|報告会|取り組み|説明|書き起こし|決算説明会|ダイジェスト')--xbrlがなく、これらのキーワードを含んでいないなら決算短信
        and description not like '%報告' and description not like '%報告書' --報告で終わるタイトルは決算短信ではない
        and description not like '%決算' --決算で終わるタイトルは決算短信ではない ※[日本基準]などついているはず
        --and parse_date('%Y%m%d',_table_suffix) between '{start_date}' and '{end_date}' 
),
need_data as(--ETFなどのデータも入ってるので上場銘柄(廃止含む)のみにする
    select
        t1.*,
    from
        get_summary_sql as  t1
    inner join
        stock_codes as t2
        on t1.stock_code = t2.stock_code
)
--取得時に使用しているmasterのうち、xbrl,pdfどちらからも取れてない,かつrefine_masterに記述がない,かつ訂正じゃない
select
    t1.date,
    t1.stock_code,
    t1.description,
    t1.pdf,
    concat('https://www2.jpx.co.jp',t1.pdf) as prd_url,
    concat('https://www2.jpx.co.jp',t1.xbrl) as xbrl_url,
    substr(t1.pdf,13,18) as pdf_filename,
    substr(t1.xbrl,13,18) as xbrl_filename
from
    need_data as t1
left join
    securities_report_prd.all_summary as t2
    on t1.stock_code = t2.stock_code and t1.date = t2.release_date and t1.description = t2.title 
left join
    spreadsheet_link.refine_master as t3
    on t1.stock_code = t3.stock_code and t1.date = t3.release_date and t1.description = t3.title
where
    t2.stock_code is null and t3.stock_code is null 
order by 2,1