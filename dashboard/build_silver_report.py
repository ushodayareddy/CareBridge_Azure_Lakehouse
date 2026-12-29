"""Build the Silver-based CareBridge PBIP from the verified MySQL aggregate snapshot."""
import base64
import csv
import hashlib
import json
from pathlib import Path
import uuid
import zlib

ROOT = Path(__file__).resolve().parent / "silver"
REPORT = ROOT / "CareBridge_Silver.Report"
MODEL = ROOT / "CareBridge_Silver.SemanticModel"
SNAPSHOT = ROOT / "data/carebridge_silver.csv"
SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition"
TABLE = "Activity"

def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

def ident(value):
    return hashlib.sha256(value.encode()).hexdigest()[:20]

def literal(value):
    return {"expr": {"Literal": {"Value": value}}}

def quote(value):
    return "'" + value.replace("'", "''") + "'"

def title(value):
    return [{"properties": {"show": literal("true"), "text": literal(quote(value))}}]

def projection(name, measure=False):
    kind = "Measure" if measure else "Column"
    return {"field": {kind: {"Expression": {"SourceRef": {"Entity": TABLE}}, "Property": name}},
            "queryRef": f"{TABLE}.{name}", "nativeQueryRef": name}

def visual(page, label, kind, box, roles=None, objects=None, caption=None):
    name = ident(page + "/" + label)
    x, y, width, height = box
    position = dict(x=x, y=y, width=width, height=height, z=1000, tabOrder=1000)
    body = {"visualType": kind}
    if roles:
        body["query"] = {"queryState": {key: {"projections": vals} for key, vals in roles.items()}}
    if objects:
        body["objects"] = objects
    if caption:
        body["visualContainerObjects"] = {"title": title(caption)}
    write_json(REPORT / "definition" / "pages" / page / "visuals" / name / "visual.json",
               {"$schema": f"{SCHEMA}/visualContainer/2.9.0/schema.json",
                "name": name, "position": position, "visual": body})

def text(page, label, message, box, size, color):
    paragraphs = [{"textRuns": [{"value": message, "textStyle": {
        "fontFamily": "Segoe UI Semibold", "fontSize": f"{size}px", "color": color}}],
        "horizontalTextAlignment": "left"}]
    visual(page, label, "textbox", box, objects={"general": [{"properties": {"paragraphs": paragraphs}}]})

def slicer(page, field, label, x):
    objects = {"data": [{"properties": {"mode": literal("'Dropdown'")}}],
               "header": [{"properties": {"show": literal("true"), "text": literal(quote(label))}}]}
    visual(page, "slicer-" + field, "slicer", (x, 82, 290, 76),
           {"Values": [projection(field)]}, objects)

def cards(page, measures):
    visual(page, "kpis", "cardVisual", (24, 164, 1232, 106),
           {"Data": [projection(m, True) for m in measures]})

def chart(page, label, kind, field, measures, box):
    visual(page, label, kind, box, {"Category": [projection(field)],
           "Y": [projection(m, True) for m in measures]}, caption=label)

def table(page, label, fields, measures, box):
    visual(page, label, "tableEx", box, {"Values": [projection(f) for f in fields] +
           [projection(m, True) for m in measures]}, caption=label)


def measure_definitions():
    measures = []
    def add(name, expression, fmt="#,0"):
        measures.append({"name": name, "expression": expression, "formatString": fmt})
    def total(name, column, record, fmt="#,0"):
        add(name, f'CALCULATE(SUM(Activity[{column}]), Activity[record_type] = "{record}")', fmt)
    for name, column in (("Total appointments", "appointments"), ("Completed appointments", "completed_appointments"),
                         ("Cancelled appointments", "cancelled_appointments"), ("No-show appointments", "no_show_appointments")):
        total(name, column, "APPOINTMENT")
    for name, numerator in (("Completion rate", "Completed appointments"), ("Cancellation rate", "Cancelled appointments"),
                            ("No-show rate", "No-show appointments")):
        add(name, f"DIVIDE([{numerator}], [Total appointments])", "0.0%")
    total("Total visits", "visits", "VISIT")
    money = '"₹"#,##0.00'
    for name, column in (("Gross revenue", "gross_revenue"), ("Total discounts", "discounts"), ("Net revenue", "net_revenue")):
        total(name, column, "BILL", money)
    total("Bills", "bill_count", "BILL")
    total("Successful collections", "successful_collections", "PAYMENT", money)
    add("Collection to revenue", "DIVIDE([Successful collections], [Net revenue])", "0.0%")
    for name, column in (("Processed records", "processed_records"), ("Accepted records", "accepted_records"),
                         ("Rejected records", "rejected_records"), ("Duplicate records", "duplicate_records")):
        total(name, column, "QUALITY")
    add("Acceptance rate", "DIVIDE([Accepted records], [Processed records])", "0.0%")
    for name, column in (("Control comparisons", "comparison_count"), ("Matching controls", "matching_comparisons"),
                         ("Mismatching controls", "mismatching_comparisons")):
        total(name, column, "RECON")
    return measures


def build_model():
    data = SNAPSHOT.read_bytes()
    with SNAPSHOT.open(encoding="utf-8", newline="") as handle:
        fields = next(csv.reader(handle))
    dates = {"activity_date", "month_start"}
    integers = {"appointments", "completed_appointments", "cancelled_appointments", "no_show_appointments",
                "visits", "bill_count", "processed_records", "accepted_records", "rejected_records",
                "duplicate_records", "comparison_count", "matching_comparisons", "mismatching_comparisons"}
    money = {"gross_revenue", "discounts", "net_revenue", "successful_collections"}
    columns, transforms = [], []
    for field in fields:
        typ, mtype = (("dateTime", "type date") if field in dates else ("int64", "Int64.Type") if field in integers
                      else ("decimal", "Currency.Type") if field in money else ("string", "type text"))
        col = {"name": field, "dataType": typ, "sourceColumn": field, "summarizeBy": "none"}
        if field in dates: col["formatString"] = "yyyy-MM-dd" if field == "activity_date" else "yyyy-MM"
        columns.append(col)
        transforms.append("{" + json.dumps(field) + ", " + mtype + "}")
    compressor = zlib.compressobj(level=9, wbits=-15)
    encoded = base64.b64encode(compressor.compress(data) + compressor.flush()).decode("ascii")
    expression = ["let", '  Bytes = Binary.Decompress(Binary.FromText("' + encoded + '", BinaryEncoding.Base64), Compression.Deflate),',
                  '  Csv = Csv.Document(Bytes, [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),',
                  "  Headers = Table.PromoteHeaders(Csv, [PromoteAllScalars=true]),",
                  "  Typed = Table.TransformColumnTypes(Headers, {" + ", ".join(transforms) + '}, "en-US")', "in", "  Typed"]
    model = {"name": "CareBridge_Silver", "compatibilityLevel": 1600, "model": {
        "culture": "en-US", "sourceQueryCulture": "en-US", "defaultPowerBIDataSourceVersion": "powerBI_V3",
        "tables": [{"name": TABLE, "columns": columns, "measures": measure_definitions(),
                    "partitions": [{"name": TABLE, "mode": "import", "source": {"type": "m", "expression": expression}}]}]}}
    write_json(MODEL / "model.bim", model)
    write_json(MODEL / "definition.pbism", {"version": "1.0", "settings": {}})
    write_json(MODEL / ".platform", {"$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "SemanticModel", "displayName": "CareBridge Silver"},
        "config": {"version": "2.0", "logicalId": str(uuid.uuid5(uuid.NAMESPACE_URL, "carebridge-silver-model"))}})


def build_report():
    names = ["Clinic Performance", "Revenue & Payments", "Data Quality & Reconciliation", "Clinic Operational Scorecard"]
    # Preserve the preliminary report's page identifiers and layout conventions in this separate project.
    ids = ["8f239cbc46a147daae19", "c083323803a3b14e7889", "7c71c463d1d3600c7e2f", "cd2dd79418221d516358"]
    for name, page in zip(names, ids):
        write_json(REPORT / "definition/pages" / page / "page.json", {
            "$schema": f"{SCHEMA}/page/2.1.0/schema.json", "name": page, "displayName": name,
            "displayOption": "FitToPage", "height": 720, "width": 1280})
        text(page, "heading", "CareBridge  |  " + name, (24, 0, 1220, 48), 20, "#14324A")
        text(page, "scope", "POST-CDC SILVER  •  Verified MySQL snapshot  •  Final Gold integration pending",
             (24, 47, 1220, 35), 12, "#37687A")
        if name == names[2]:
            slicer(page, "dataset_name", "Dataset or control", 24)
            slicer(page, "batch_id", "Batch", 334)
        else:
            for field, label, x in (("activity_date", "Activity date (UTC)", 24), ("clinic_name", "Clinic", 334),
                                    ("city", "City", 644), ("booking_channel", "Booking channel", 954)):
                slicer(page, field, label, x)
    p = ids[0]
    cards(p, ["Total appointments", "Completed appointments", "Cancelled appointments", "No-show appointments", "Completion rate"])
    chart(p, "Daily appointments", "lineChart", "activity_date", ["Total appointments"], (24, 282, 760, 410))
    chart(p, "Appointments by clinic", "clusteredBarChart", "clinic_name", ["Total appointments"], (800, 282, 456, 198))
    chart(p, "Booking channels", "clusteredColumnChart", "booking_channel", ["Total appointments"], (800, 488, 456, 204))
    p = ids[1]
    cards(p, ["Gross revenue", "Total discounts", "Net revenue", "Successful collections", "Collection to revenue"])
    chart(p, "Monthly revenue", "lineChart", "month_start", ["Gross revenue", "Total discounts", "Net revenue"], (24, 282, 760, 410))
    chart(p, "Bills by payment classification", "clusteredBarChart", "payment_category", ["Bills"], (800, 282, 456, 198))
    chart(p, "Billing status", "clusteredColumnChart", "bill_status", ["Bills"], (800, 488, 456, 204))
    p = ids[2]
    cards(p, ["Processed records", "Accepted records", "Rejected records", "Duplicate records", "Acceptance rate"])
    chart(p, "Silver records by dataset", "clusteredColumnChart", "dataset_name",
          ["Processed records", "Accepted records", "Rejected records", "Duplicate records"], (24, 282, 690, 410))
    table(p, "Silver validation · Gold pending", ["dataset_name", "validation_status", "gold_reconciliation"],
          ["Processed records", "Rejected records"], (730, 282, 526, 260))
    visual(p, "control-comparisons", "cardVisual", (730, 550, 526, 142),
           {"Data": [projection(m, True) for m in ["Control comparisons", "Matching controls", "Mismatching controls"]]},
           caption="Reported financial controls")
    p = ids[3]
    cards(p, ["Total appointments", "Total visits", "Net revenue", "Successful collections", "Completion rate"])
    table(p, "Clinic operational scorecard", ["clinic_name", "city"], ["Total appointments", "Completion rate",
          "Cancellation rate", "No-show rate", "Total visits", "Net revenue", "Successful collections"], (24, 282, 1232, 410))
    write_json(REPORT / "definition/pages/pages.json", {"$schema": f"{SCHEMA}/pagesMetadata/1.1.0/schema.json",
               "pageOrder": ids, "activePageName": ids[0]})
    write_json(REPORT / "definition/report.json", {"$schema": f"{SCHEMA}/report/3.5.0/schema.json",
               "settings": {"useStylableVisualContainerHeader": True, "exportDataMode": "AllowSummarized"}})
    write_json(REPORT / "definition/version.json", {"$schema": f"{SCHEMA}/versionMetadata/1.0.0/schema.json", "version": "2.0.0"})
    write_json(REPORT / "definition.pbir", {"version": "4.0", "datasetReference": {"byPath": {"path": "../CareBridge_Silver.SemanticModel"}}})
    write_json(REPORT / ".platform", {"$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "Report", "displayName": "CareBridge Healthcare Analytics Dashboard - Silver"},
        "config": {"version": "2.0", "logicalId": str(uuid.uuid5(uuid.NAMESPACE_URL, "carebridge-silver-report"))}})
    write_json(ROOT / "CareBridge_Silver.pbip", {"version": "1.0", "artifacts": [{"report": {"path": "CareBridge_Silver.Report"}}],
               "settings": {"enableAutoRecovery": True}})


if __name__ == "__main__":
    build_model()
    build_report()
    print("Built the four-page Silver PBIP from the verified MySQL snapshot.")
