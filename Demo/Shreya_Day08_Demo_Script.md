# Shreya's Day 08 demonstration

## Narration, approximately three minutes

1. **Role** — “I handled data quality, reconciliation and SQL analytics for
   Missions E and F. I preserved the team’s Silver processing and integrated
   the published Gold outputs into a separate reporting layer.”
2. **Validation** — Show `gold_independent_validation.json`. “I rebuilt each
   Gold table from the post-CDC Silver records. All seven tables and all 18
   reported checks matched. The source CDC replay also matched Silver.”
3. **Finance** — Show the MySQL verification report. “Net revenue is INR
   71,123,382.00, successful collections are INR 63,029,526.73 and the net
   balance is INR 8,093,855.27. The corrected bill remains one bill, and the
   reconciliation identifies overpayments as negative balances.”
4. **SQL** — Run the Gold verification script or open the seven queries in
   Workbench. Show the payment categories and the historical lookup. “The
   historical query uses the start-inclusive, end-exclusive SCD2 interval.”
5. **Dashboard** — If the Gold project has refreshed successfully, show the
   four pages in order. Explain clinic filtering, billing-month revenue and
   the independent validation checks. If Desktop refresh is still blocked,
   show the project files and disclose that the PBIX is pending.
6. **GitHub** — Open PR #3 and show the actual latest commit and test results.
   “My changes are on my individual branch and the PR remains open for review.”

## Recording steps

Open the Gold PBIP in Power BI Desktop and refresh it before recording. Open
the validation JSON and MySQL Workbench in separate windows. Open Snipping Tool,
select Record > New, and select the report and editor area. Enable the microphone
if available. Record the sequence above while avoiding credentials. Select
Stop, review the recording, and save it as
`Demo/Shreya_Day08_Demo.mp4`. The recording must be made in the actual desktop
session. No video is included until it has been recorded and reviewed.
