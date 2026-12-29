"""Build a separate Gold PBIP and privacy-safe CSV snapshots from MySQL.

Set the GoldFolder Power Query parameter to the project's data directory after
moving the project. Open the project in Desktop to refresh and export a PBIX.
"""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'sql/mission_f'))
from mysql_connection import connect
from quality.gold_validation import GOLD, SPECS, read, run

DEST = Path(__file__).resolve().parent / 'gold'
REPORT = DEST / 'CareBridge_Gold.Report'
MODEL = DEST / 'CareBridge_Gold.SemanticModel'
SCHEMA = 'https://developer.microsoft.com/json-schemas/fabric/item/report/definition'
MONEY = {'gross_revenue','total_discount','net_revenue','collections','net_balance','net_amount','paid_amount','balance'}
INTEGER = {'total_appointments','completed','cancelled','no_show','total_visits','visit_count','source_sequence'}
RATES = {'completed_rate','cancelled_rate','no_show_rate'}


def write(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')


def ident(s): return hashlib.sha256(s.encode()).hexdigest()[:20]
def literal(s): return {'expr': {'Literal': {'Value': s}}}
def quote(s): return "'" + s.replace("'", "''") + "'"
def projection(table, field, measure=False):
    return {'field': {'Measure' if measure else 'Column': {'Expression': {'SourceRef': {'Entity': table}}, 'Property': field}},
            'queryRef': f'{table}.{field}', 'nativeQueryRef': field}


def visual(page, label, kind, box, roles=None, objects=None, caption=None):
    name = ident(page + '/' + label); x,y,w,h = box
    body = {'visualType':kind}
    if roles: body['query'] = {'queryState':{k:{'projections':v} for k,v in roles.items()}}
    if objects: body['objects'] = objects
    if caption: body['visualContainerObjects'] = {'title':[{'properties':{'show':literal('true'),'text':literal(quote(caption))}}]}
    write(REPORT / 'definition/pages' / page / 'visuals' / name / 'visual.json',
          {'$schema':f'{SCHEMA}/visualContainer/2.9.0/schema.json','name':name,
           'position':dict(x=x,y=y,width=w,height=h,z=1000,tabOrder=1000),'visual':body})


def text(page, label, message, box, size, color):
    paragraphs = [{'textRuns':[{'value':message,'textStyle':{'fontFamily':'Segoe UI Semibold','fontSize':f'{size}px','color':color}}],
                   'horizontalTextAlignment':'left'}]
    visual(page,label,'textbox',box,objects={'general':[{'properties':{'paragraphs':paragraphs}}]})


def snapshot(prompt_password=False):
    conn = connect(prompt_password); cur = conn.cursor(dictionary=True, buffered=True); tables = {}
    try:
        cur.execute('USE CareBridge_Analytics_DB')
        cur.execute('SELECT batch_id FROM gold_loads ORDER BY loaded_at DESC LIMIT 1')
        batch = cur.fetchone()['batch_id']
        for name in SPECS:
            cur.execute(f'SELECT * FROM gold_{name} WHERE batch_id=%s ORDER BY 1, 2', (batch,))
            rows = cur.fetchall(); fields = list(rows[0])
            tables['gold_' + name] = (fields, rows)
        fields = ['clinic_id','clinic_name','clinic_city','region']
        rows = [{f:r[f] for f in fields} for r in tables['gold_clinic_scorecard'][1]]
        tables['DimClinic'] = (fields, rows)
        checks = json.loads((ROOT / 'docs/Testing_Report/gold_independent_validation.json').read_text(encoding='utf-8'))
        if checks['status'] != 'PASS' or checks['batch_id'] != batch: raise ValueError('Gold checks do not match database batch')
        tables['GoldChecks'] = (['check_name','status'], [dict(check_name=c['check'],status=c['status']) for c in checks['checks']])
        return tables
    finally:
        cur.close(); conn.close()


def verified_export_snapshot():
    """Offline fallback after the MySQL loader has verified every stored row."""
    validation = run()
    sql = json.loads((ROOT / 'docs/Testing_Report/gold_mysql_verification.json').read_text(encoding='utf-8'))
    if (validation['status'] != 'PASS' or sql['status'] != 'PASS' or sql['batch'] != validation['batch_id']
            or sql.get('run_id') != validation['run_id']):
        raise ValueError('Gold export and verified MySQL report do not agree')
    tables = {'gold_' + name:read(GOLD / (name + '.csv')) for name in SPECS}
    fields = ['clinic_id','clinic_name','clinic_city','region']
    tables['DimClinic'] = (fields,[{f:r[f] for f in fields} for r in tables['gold_clinic_scorecard'][1]])
    tables['GoldChecks'] = (['check_name','status'],[dict(check_name=c['check'],status=c['status']) for c in validation['checks']])
    return tables


def model_table(name, fields, rows):
    buffer = io.StringIO(newline=''); writer = csv.DictWriter(buffer, fieldnames=fields, lineterminator='\n'); writer.writeheader()
    for row in rows:
        writer.writerow({k:('' if v is None else v.isoformat(sep=' ') if hasattr(v,'hour') else v.isoformat() if hasattr(v,'isoformat')
                            else str(v) if isinstance(v,str) else str(bool(v)) if k == 'current_flag' else str(v)) for k,v in row.items()})
    data = DEST / 'data'; data.mkdir(parents=True, exist_ok=True)
    (data / (name + '.csv')).write_text(buffer.getvalue(), encoding='utf-8', newline='')
    columns, transforms = [], []
    for field in fields:
        if field in INTEGER: typ, m = 'int64','Int64.Type'
        elif field in MONEY or field in RATES: typ, m = 'decimal','Currency.Type' if field in MONEY else 'type number'
        elif field in ('effective_from','effective_to','appointment_date'): typ, m = 'dateTime','type datetime'
        elif field == 'current_flag': typ, m = 'boolean','type logical'
        else: typ, m = 'string','type text'
        columns.append(dict(name=field,dataType=typ,sourceColumn=field,summarizeBy='none'))
        transforms.append('{' + json.dumps(field) + ', ' + m + '}')
    expression = ['let', '  Bytes = File.Contents(GoldFolder & "\\' + name + '.csv"),',
                  '  Csv = Csv.Document(Bytes, [Delimiter=",", Encoding=65001, QuoteStyle=QuoteStyle.Csv]),',
                  '  Headers = Table.PromoteHeaders(Csv, [PromoteAllScalars=true]),',
                  '  Typed = Table.TransformColumnTypes(Headers, {' + ', '.join(transforms) + '}, "en-US")', 'in', '  Typed']
    return dict(name=name,columns=columns,partitions=[dict(name=name,mode='import',source=dict(type='m',expression=expression))])


def measures():
    out = []
    def add(name, expression, fmt='#,0'):
        out.append(dict(name=name,expression=expression,formatString=fmt))
    for title, table, field in [
        ('Total appointments','gold_clinic_scorecard','total_appointments'),('Completed appointments','gold_clinic_scorecard','completed'),
        ('Cancelled appointments','gold_clinic_scorecard','cancelled'),('No-show appointments','gold_clinic_scorecard','no_show'),
        ('Daily appointments','gold_daily_appointments','total_appointments'),('Total visits','gold_clinic_scorecard','total_visits'),
        ('Visit frequency','gold_patient_visit_frequency','visit_count')]: add(title, f'SUM({table}[{field}])')
    for title, numerator in [('Completion rate','Completed appointments'),('Cancellation rate','Cancelled appointments'),('No-show rate','No-show appointments')]:
        add(title,f'DIVIDE([{numerator}], [Total appointments])','0.0%')
    for title, field in [('Gross revenue','gross_revenue'),('Total discounts','total_discount'),('Net revenue','net_revenue'),
                         ('Successful collections','collections'),('Net balance','net_balance')]:
        add(title,f'SUM(gold_monthly_revenue[{field}])','"₹"#,##0.00')
    add('Bills','COUNTROWS(gold_billing_reconciliation)')
    add('Patients','COUNTROWS(gold_patient_visit_frequency)')
    add('Gold checks','COUNTROWS(GoldChecks)')
    add('Failed Gold checks','CALCULATE(COUNTROWS(GoldChecks), GoldChecks[status] <> "PASS") + 0')
    add('Financial equation difference','[Net revenue] - [Successful collections] - [Net balance]','"₹"#,##0.00')
    return out


def build(verified_export=False, prompt_password=False):
    tables = [model_table(name,*data) for name,data in (verified_export_snapshot() if verified_export else snapshot(prompt_password)).items()]
    run_id = json.loads((ROOT / 'docs/Testing_Report/gold_independent_validation.json').read_text(encoding='utf-8'))['run_id']
    next(t for t in tables if t['name']=='gold_clinic_scorecard')['measures'] = measures()
    relationships = [dict(name='Clinic_' + name,fromTable=name,fromColumn='clinic_id',toTable='DimClinic',toColumn='clinic_id',
                          crossFilteringBehavior='oneDirection') for name in ('gold_clinic_scorecard','gold_daily_appointments',
                          'gold_appointment_performance','gold_monthly_revenue','gold_billing_reconciliation')]
    # A portable default avoids committing a machine-specific user path.
    folder = r'C:\CareBridge\dashboard\gold\data'
    expressions = [dict(name='GoldFolder',kind='m',expression='"' + folder + '" meta [IsParameterQuery=true, Type="Text", IsParameterQueryRequired=true]')]
    write(MODEL / 'model.bim',dict(name='CareBridge_Gold',compatibilityLevel=1600,model=dict(culture='en-US',sourceQueryCulture='en-US',
          defaultPowerBIDataSourceVersion='powerBI_V3',tables=tables,relationships=relationships,expressions=expressions)))
    write(MODEL / 'definition.pbism',dict(version='1.0',settings={}))
    for path, typ, title, seed in [(MODEL,'SemanticModel','CareBridge Gold','carebridge-gold-model'),
                                  (REPORT,'Report','CareBridge Healthcare Analytics Dashboard - Gold','carebridge-gold-report')]:
        write(path / '.platform',{'$schema':'https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json',
              'metadata':dict(type=typ,displayName=title),'config':dict(version='2.0',logicalId=str(uuid.uuid5(uuid.NAMESPACE_URL,seed)))})
    names = ['Clinic Performance','Revenue & Payments','Data Quality & Reconciliation','Clinic Operational Scorecard']
    ids = [ident('gold/' + n) for n in names]
    def measure(name): return projection('gold_clinic_scorecard',name,True)
    def chart(p,label,kind,table,field,ms,box):
        visual(p,label,kind,box,{'Category':[projection(table,field)],'Y':[measure(m) for m in ms]},caption=label)
    def cards(p,ms): visual(p,'kpis','cardVisual',(24,164,1232,106),{'Data':[measure(m) for m in ms]})
    def table(p,label,cols,ms,box):
        visual(p,label,'tableEx',box,{'Values':[projection(t,f) for t,f in cols]+[measure(m) for m in ms]},caption=label)
    for p,n in zip(ids,names):
        write(REPORT / 'definition/pages' / p / 'page.json',{'$schema':f'{SCHEMA}/page/2.1.0/schema.json','name':p,
              'displayName':n,'displayOption':'FitToPage','height':720,'width':1280})
        text(p,'heading','CareBridge  |  ' + n,(24,0,1220,48),20,'#14324A')
        text(p,'scope','POST-CDC GOLD  |  Verified snapshot  |  Run ' + run_id,(24,47,1220,35),12,'#37687A')
        if p != ids[2]:
            visual(p,'clinic-filter','slicer',(24,82,290,76),{'Values':[projection('DimClinic','clinic_name')]},
                   {'data':[{'properties':{'mode':literal("'Dropdown'")}}]})
            visual(p,'city-filter','slicer',(330,82,290,76),{'Values':[projection('DimClinic','clinic_city')]},
                   {'data':[{'properties':{'mode':literal("'Dropdown'")}}]})
    p=ids[0]
    cards(p,['Total appointments','Completed appointments','Cancelled appointments','No-show appointments','Completion rate'])
    chart(p,'Daily appointments','lineChart','gold_daily_appointments','appointment_date',['Daily appointments'],(24,282,760,410))
    chart(p,'Appointments by clinic','clusteredBarChart','DimClinic','clinic_name',['Total appointments'],(800,282,456,204))
    chart(p,'Booking channels','clusteredColumnChart','gold_daily_appointments','booking_channel',['Daily appointments'],(800,494,456,198))
    p=ids[1]
    cards(p,['Net revenue','Successful collections','Net balance','Gross revenue','Total discounts'])
    chart(p,'Revenue by bill month','lineChart','gold_monthly_revenue','bill_month',['Net revenue','Successful collections'],(24,282,760,410))
    chart(p,'Bills by payment category','clusteredBarChart','gold_billing_reconciliation','payment_category',['Bills'],(800,282,456,410))
    p=ids[2]
    cards(p,['Gold checks','Failed Gold checks','Financial equation difference'])
    table(p,'Independent Gold validation checks',[('GoldChecks','check_name'),('GoldChecks','status')],[],(24,282,760,410))
    chart(p,'Bills by classification','clusteredBarChart','gold_billing_reconciliation','payment_category',['Bills'],(800,282,456,410))
    p=ids[3]
    cards(p,['Total appointments','Total visits','Net revenue','Successful collections','Completion rate'])
    table(p,'Clinic operational scorecard',[('DimClinic','clinic_name'),('DimClinic','clinic_city')],
          ['Total appointments','Completion rate','Cancellation rate','No-show rate','Total visits','Net revenue','Successful collections'],(24,282,1232,290))
    chart(p,'Patient visit frequency distribution - all clinics','clusteredColumnChart','gold_patient_visit_frequency','visit_count',['Patients'],(24,580,760,112))
    write(REPORT / 'definition/pages/pages.json',{'$schema':f'{SCHEMA}/pagesMetadata/1.1.0/schema.json','pageOrder':ids,'activePageName':ids[0]})
    write(REPORT / 'definition/report.json',{'$schema':f'{SCHEMA}/report/3.5.0/schema.json','settings':{'useStylableVisualContainerHeader':True,'exportDataMode':'AllowSummarized'}})
    write(REPORT / 'definition/version.json',{'$schema':f'{SCHEMA}/versionMetadata/1.0.0/schema.json','version':'2.0.0'})
    write(REPORT / 'definition.pbir',{'version':'4.0','datasetReference':{'byPath':{'path':'../CareBridge_Gold.SemanticModel'}}})
    write(DEST / 'CareBridge_Gold.pbip',{'version':'1.0','artifacts':[{'report':{'path':'CareBridge_Gold.Report'}}],
          'settings':{'enableAutoRecovery':True}})


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--verified-export', action='store_true', help='Use Gold exports previously verified against MySQL')
    parser.add_argument('--prompt-password', action='store_true')
    args = parser.parse_args()
    build(args.verified_export, args.prompt_password); print('Gold PBIP built from verified Gold data:', DEST)
