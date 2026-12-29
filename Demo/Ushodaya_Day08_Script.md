# Ushodaya Namala | Day 08 recording guide

Target a team video of 7–9 minutes. Use the saved results for the walkthrough. Hide account details, credentials and notifications. Text in italics is a screen cue.

## 01 · Introduction · 0:00–0:40

*Open the README and architecture diagram.*

Hello, I’m Ushodaya Namala, team lead for CareBridge. We built a local version of an Azure healthcare lakehouse for twenty clinics. Our main question was how to keep revenue accurate when a correction arrives twice. We also needed to answer historical questions when patient details change. Jyothsna will show how we ingested seven synthetic datasets and tested recovery.

## 02 · Jyothsna · 0:40–2:20

*Insert Jyothsna’s recording covering the ingestion ledger, replay, watermark recovery and simulated access controls.*

## 03 · Ushodaya · 2:20–5:00

*Show Evidence/Ushodaya/12_Bronze_Replay.log and 13_Silver_Processing.log.*

Bronze preserved 52,531 input records. When I repeated the same batch, all seven datasets were skipped and the count stayed unchanged. The Silver step checked 52,520 base rows. The other eleven were change events, which I processed separately. The Spark reader uses the verified Landing snapshot. Consuming the ingestion ledger directly is a remaining integration task.

*Show 16_Actual_CDC_Integration.log. Point to P00001 and P05001.*

Two deliveries were identical replays. For patient P00001, the Chennai event arrived after Mumbai but had an earlier source sequence. I ordered the events by sequence and used effective dates to reconstruct the timeline. We can see Bengaluru, Chennai, Mumbai and finally Pune. For P05001, I closed the last historical version at deletion and excluded that patient from active reporting.

*Point to B000001 and the payment category summary.*

The hospital collected 2,849 rupees and 40 paise. A correction reduced the bill by 150 rupees. That correction arrived twice. The pipeline applied it once and classified the bill as overpaid. This is why we keep collections separate from revenue.

*Show 19_Spark_Performance.log and outputs/gold_validation.json.*

I compared two joins using the same cached inputs. Broadcasting twenty clinics reduced the median time by 20.56 percent across six local trials. Both methods returned identical rows. Before publishing Gold, we ran Shreya’s independent validation and checked the totals again. Shreya will now show the SQL analysis and reconciliation.

## 04 · Shreya · 5:00–7:00

*Insert Shreya’s recording. Identify which outputs are post-CDC Silver and which are Gold. Include dashboard footage only if available.*

## 05 · Conclusion · 7:00–7:40

*Show Evidence/Ushodaya/23_End_To_End_Pipeline.log and the seven files under outputs/gold_csv/ce3d782ff6b2/.*

After an interruption at stage seven, I restarted the workflow from stage one. All ten stages completed in just over two minutes. We published seven Gold tables. The net balance was about 80.94 lakh rupees after credits. The run report records timings and the Gold run identifier so reviewers can trace those results. MySQL reporting runs separately. Thank you.
