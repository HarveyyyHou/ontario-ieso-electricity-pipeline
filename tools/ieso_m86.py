"""Batch 8.6 operator helper. Only anchor/run commands write Azure state; both require --execute."""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import date, datetime, timedelta, timezone
import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
BASELINE = 'c882da73784be251ff08b8463fb3cd4a13605533'
RG, FACTORY = 'ieso_development', 'adf-ieso-dev-024ed7af'
ACCOUNT, TABLE = 'iesodev001', 'iesoingestion'
JOB = '982629557854815'
EST = timezone(timedelta(hours=-5))
CONTROL = 'm7_control'


def now():
    return datetime.now(timezone.utc)


def day(value):
    result = date.fromisoformat(value)
    if result.isoformat() != value:
        raise ValueError('Use YYYY-MM-DD dates.')
    return result


def window(start, end):
    first, last = day(start), day(end)
    if last - first != timedelta(days=1):
        raise ValueError('This demonstration requires exactly two consecutive dates.')
    if (start, end) not in {('2026-12-03', '2026-12-04'), ('2026-12-04', '2026-12-05')}:
        raise ValueError('Use the approved December 3–4 or December 4–5 window.')
    if last >= datetime.now(EST).date():
        raise ValueError('Both delivery dates must have ended in fixed EST (UTC−05:00).')
    return first, last


def write(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('x', encoding='utf-8') as handle:
        json.dump(value, handle, indent=2, default=str)
        handle.write('\n')


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8-sig'))


def cli(args):
    p = subprocess.run(['az', *args, '--output', 'json'], capture_output=True, text=True, timeout=120)
    if p.returncode:
        raise ValueError('Azure CLI failed: ' + ' '.join(args[:3]) +
                         '. Check the existing Cloud Shell session and permissions; no login was attempted.')
    return json.loads(p.stdout)


def context():
    account = cli(['account', 'show'])
    return {'subscription_id': account['id'], 'subscription_name': account['name']}


def arm(ctx, suffix, method='get', body=None):
    url = ('https://management.azure.com/subscriptions/' + ctx['subscription_id'] +
           '/resourceGroups/' + RG + '/providers/Microsoft.DataFactory/factories/' + FACTORY +
           '/' + suffix + '?api-version=2018-06-01')
    args = ['rest', '--method', method, '--url', url]
    if body is not None:
        args += ['--headers', 'Content-Type=application/json', '--body', json.dumps(body)]
    return cli(args)


def table_client():
    from azure.core.credentials import AzureNamedKeyCredential
    from azure.data.tables import TableClient
    # Existing CLI session retrieves the key internally; never print, save, or pass it in argv.
    keys = cli(['storage', 'account', 'keys', 'list', '--resource-group', RG, '--account-name', ACCOUNT])
    if not keys:
        raise ValueError('No permitted Storage key was returned.')
    return TableClient('https://' + ACCOUNT + '.table.core.windows.net', TABLE,
                       credential=AzureNamedKeyCredential(ACCOUNT, keys[0]['value']),
                       retry_total=1, connection_timeout=5, read_timeout=15)


def get_cursor(table):
    from azure.core.exceptions import ResourceNotFoundError
    try:
        entity = table.get_entity(CONTROL, 'cursor')
    except ResourceNotFoundError:
        return {'entity': None, 'etag': None}
    return {'entity': json.loads(json.dumps(dict(entity), default=str)), 'etag': entity.metadata['etag']}


def guards(ctx):
    triggers = arm(ctx, 'triggers').get('value', [])
    trigger_states = {x['name']: x['properties'].get('runtimeState') for x in triggers}
    if any(v != 'Stopped' for v in trigger_states.values()):
        raise ValueError('Every factory trigger must be Stopped before this demonstration.')
    body = {'lastUpdatedAfter': (now() - timedelta(days=90)).isoformat(),
            'lastUpdatedBefore': (now() + timedelta(minutes=5)).isoformat()}
    active = []
    for _ in range(100):
        result = arm(ctx, 'queryPipelineRuns', 'post', body)
        active += [x['runId'] for x in result.get('value', [])
                   if x.get('pipelineName', '').startswith('pl_ieso_') and
                   x.get('status') in {'InProgress', 'Queued', 'Canceling'}]
        token = result.get('continuationToken')
        if not token:
            break
        body['continuationToken'] = token
    else:
        raise ValueError('Run-list pagination exceeded the bound; cannot establish idle state.')
    if active:
        raise ValueError('IESO pipeline work is still active: ' + ', '.join(active))
    return trigger_states


def state(output):
    ctx = context()
    trigger_states = guards(ctx)
    with table_client() as table:
        cursor = get_cursor(table)
    result = {**ctx, 'observed_utc': now().isoformat(), 'cursor': cursor,
              'trigger_states': trigger_states, 'active_ieso_runs': [],
              'note': 'Cursor is a planning watermark; verify data coverage separately.'}
    write(output, result)
    print(json.dumps(result, indent=2, default=str))


def compare_cursor(saved, current):
    if saved['entity'] != current['entity'] or saved['etag'] != current['etag']:
        raise ValueError('Cursor changed since the saved check. Do not overwrite it; inspect again.')


def anchor(saved_path, start, end, output, execute):
    if Path(output).exists():
        raise ValueError('Anchor receipt already exists. Read it; do not repeat a write.')
    first, _ = window(start, end)
    saved = read(saved_path)
    ctx = context()
    if ctx['subscription_id'] != saved['subscription_id']:
        raise ValueError('Subscription changed since the saved state.')
    guards(ctx)
    target = (first - timedelta(days=1)).isoformat()
    with table_client() as table:
        current = get_cursor(table)
        compare_cursor(saved['cursor'], current)
        existing = current['entity']
        if existing and day(existing['EndDate']) > day(target):
            raise ValueError('Cursor is ahead of this window; refuse to rewind completed progress.')
        if existing and existing['EndDate'] == target:
            result = {**saved, 'observed_utc': now().isoformat(), 'anchor_changed': False,
                      'approved_start': start, 'approved_end': end}
        else:
            if not execute:
                raise ValueError('A recorded planning-anchor change is required; review the saved state, then add --execute.')
            from azure.core import MatchConditions
            from azure.data.tables import UpdateMode
            audit_id = 'b86_anchor_' + uuid.uuid4().hex
            replacement = {'PartitionKey': CONTROL, 'RowKey': 'cursor', 'EndDate': target,
                           'BatchId': '', 'UpdatedUtc': now().isoformat()}
            audit = {'PartitionKey': CONTROL, 'RowKey': audit_id, 'Action': 'planning_anchor',
                     'PreviousCursorJson': json.dumps(current, default=str),
                     'NewCursorJson': json.dumps(replacement), 'ApprovedStart': start,
                     'ApprovedEnd': end, 'CreatedUtc': now().isoformat(),
                     'Meaning': 'Window boundary only. Does not certify collection or completeness.'}
            operations = [('create', audit)]
            if existing:
                operations.append(('update', replacement, {'mode': UpdateMode.REPLACE,
                                  'etag': current['etag'], 'match_condition': MatchConditions.IfNotModified}))
            else:
                operations.append(('create', replacement))
            # Atomic audit plus conditional cursor write in the existing table/partition.
            table.submit_transaction(operations)
            result = {**saved, 'observed_utc': now().isoformat(), 'cursor': get_cursor(table),
                      'anchor_changed': True, 'audit_row': audit_id,
                      'approved_start': start, 'approved_end': end,
                      'warning': 'Anchor is not collected data; its preceding date is included in the real batch.'}
    write(output, result)
    print(json.dumps(result, indent=2, default=str))


def planner():
    sys.path.insert(0, str(ROOT / 'functions/ieso_ingest'))
    import batches
    return batches


def preview(state_path, start, end, output):
    window(start, end)
    saved = read(state_path)
    entity = saved['cursor']['entity']
    if not entity:
        raise ValueError('Initialize the recorded planning anchor first.')
    params = {'start_date': 'auto', 'end_date': '', 'delivery_hour': 0,
              'advance_cursor': True, 'preview_only': False,
              'refresh_token': 'b86_' + start.replace('-', '') + '_' + end.replace('-', ''),
              'databricks_job_id': JOB}
    plan = planner().plan_window(params, entity['EndDate'], now().astimezone(EST).date())
    if (plan['start_date'], plan['end_date']) != (start, end) or len(plan['tasks']) != 150:
        raise ValueError('Actual automatic planner did not select exactly the approved window plus revision date.')
    result = {'created_utc': now().isoformat(), 'subscription_id': saved['subscription_id'],
              'cursor': saved['cursor'], 'parameters': params, 'plan': plan,
              'expected_reports': len(plan['tasks']), 'azure_actions': 'none'}
    write(output, result)
    print(json.dumps({k:v for k,v in result.items() if k != 'plan'}, indent=2))
    print('NEW DATES:', start, end, '| REVISION DATE:', plan['data_start_date'], '| TASKS: 150')


def validate_source(source, content, delivery, hour=0, xml=None, location='ABITIBISF-LT.AG_T1'):
    import collector, hourly, totals
    if source == 'rt_lmp':
        name = f'PUB_RealtimeEnergyLMP_{delivery:%Y%m%d}{hour:02d}.csv'
        info = collector.validate_report(content, name)
        rows = list(csv.DictReader(io.StringIO(content.decode('utf-8-sig').split('\n',1)[1])))
        slots = defaultdict(set)
        for row in rows:
            slots[row['Pricing Location']].add(int(row['Interval']))
        if not slots or any(v != set(range(1,13)) for v in slots.values()) or location not in slots:
            raise ValueError('Incomplete real-time location intervals or selected location absent.')
        return {'rows': info['RowCount'], 'entities': len(slots), 'slots_per_entity': 12}
    if source == 'rt_totals':
        prepared, info, _ = totals.combine(content, xml)
        rows = list(csv.DictReader(io.StringIO(prepared.decode('utf-8-sig'))))
        if any(r['DELIVERY DATE'] != delivery.isoformat() or int(r['HOUR']) != hour for r in rows):
            raise ValueError('Totals source date/hour differs from requested report.')
        if {int(r['INTERVAL']) for r in rows} != set(range(1,13)) or len(rows) != 12:
            raise ValueError('Totals report does not contain all 12 intervals.')
        return {'rows': len(rows), 'entities': 1, 'slots_per_entity': 12}
    _, rows = (hourly.parse_da if source == 'da_lmp' else hourly.parse_generator)(content.decode('utf-8-sig'), delivery)
    slots = defaultdict(set)
    usable_hours = set()
    nulls = 0
    for (h, entity), row in rows.items():
        slots[entity].add(h)
        usable = source == 'da_lmp' or row[4] is not None
        if usable:
            usable_hours.add(h)
        else:
            nulls += 1
    if not slots or any(v != set(range(1,25)) for v in slots.values()) or usable_hours != set(range(1,25)):
        raise ValueError('Hourly report is incomplete for the requested completed day.')
    if source == 'da_lmp' and location not in slots:
        raise ValueError('Selected pricing location is absent from day-ahead report.')
    return {'rows': len(rows), 'entities': len(slots), 'slots_per_entity': 24,
            'null_generator_outputs': nulls, 'note': 'Observed entities only; no inferred external facility roster.'}


def sources(preview_path, output, location):
    batches = planner()
    import collector, hourly, totals
    selected = read(preview_path)
    plan = selected['plan']
    window(plan['start_date'], plan['end_date'])
    path = Path(output)
    if path.exists():
        raise ValueError('Choose a new readiness evidence filename.')
    result = {'checked_utc': now().isoformat(), 'batch_id': plan['batch_id'],
              'start_date': plan['start_date'], 'end_date': plan['end_date'],
              'data_start_date': plan['data_start_date'], 'pricing_location': location,
              'all_ready': False, 'reports': [], 'error': None,
              'note': 'Public source downloads and local validation only; no Azure ingestion or compute.'}
    cache = path.parent / (path.stem + '_sources')
    cache.mkdir(parents=True, exist_ok=False)
    try:
        for task in plan['tasks']:
            source, delivery, h = task['source'], day(task['day']), task['hour']
            if source in {'rt_lmp', 'rt_totals'}:
                kind = 'RealtimeEnergyLMP' if source == 'rt_lmp' else 'RealtimeTotals'
                name = f'PUB_{kind}_{delivery:%Y%m%d}{h:02d}.csv'
                url = f'https://reports-public.ieso.ca/public/{kind}/{name}'
            else:
                kind = hourly.SOURCES[source][0]
                name = hourly.filename(source, delivery)
                url = f'{hourly.HOST}/{kind}/{name}'
            content, _ = collector.fetch_url(url, time.monotonic()+60)
            (cache / name).write_bytes(content)
            xml = None
            if source == 'rt_totals':
                xml_name = name[:-4]+'.xml'
                xml, _ = collector.fetch_url(url[:-4]+'.xml', time.monotonic()+60)
                (cache / xml_name).write_bytes(xml)
            info = validate_source(source, content, delivery, h, xml, location)
            result['reports'].append({'task_key': task['key'], 'source': source, 'url': url,
                                      'sha256': hashlib.sha256(content).hexdigest(), **info})
            print(f"{len(result['reports'])}/150 {task['key']} validated", flush=True)
            time.sleep(0.2)
        result['all_ready'] = len(result['reports']) == 150
    except Exception as exc:
        result['error'] = type(exc).__name__ + ': ' + str(exc)
    result['finished_utc'] = now().isoformat()
    write(path, result)
    print(json.dumps({k:v for k,v in result.items() if k != 'reports'}, indent=2))
    return 0 if result['all_ready'] else 2


def check_ready(selected, ready):
    plan = selected['plan']
    window(plan['start_date'], plan['end_date'])
    if ready.get('all_ready') is not True or ready.get('batch_id') != plan['batch_id'] or len(ready.get('reports', [])) != 150:
        raise ValueError('Readiness evidence does not cover this exact batch.')
    if Counter(x.get('task_key') for x in ready['reports']) != Counter(t['key'] for t in plan['tasks']):
        raise ValueError('Readiness report keys are missing, duplicated, or outside this batch.')
    if now() - datetime.fromisoformat(ready['finished_utc']) > timedelta(hours=6):
        raise ValueError('Readiness is older than six hours. Refresh public-source checks, not the cloud pipeline.')


def run(preview_path, ready_path, output, execute):
    if not execute:
        raise ValueError('Run creation requires --execute. This is the one paid pipeline run.')
    selected, ready = read(preview_path), read(ready_path)
    check_ready(selected, ready)
    ctx = context()
    if ctx['subscription_id'] != selected['subscription_id']:
        raise ValueError('Subscription differs from the preview.')
    guards(ctx)
    with table_client() as table:
        compare_cursor(selected['cursor'], get_cursor(table))
    first, last = day(selected['plan']['start_date']), day(selected['plan']['end_date'])
    if day(selected['cursor']['entity']['EndDate']) + timedelta(days=1) != first:
        raise ValueError('Preview no longer describes the cursor\'s next two dates.')
    expected = {'start_date':'auto','end_date':'','delivery_hour':0,'advance_cursor':True,
                'preview_only':False,'refresh_token':'b86_'+first.strftime('%Y%m%d')+'_'+last.strftime('%Y%m%d'),
                'databricks_job_id':JOB}
    if selected['parameters'] != expected:
        raise ValueError('Run parameters differ from the approved automatic operation.')
    folder = Path(output)
    folder.mkdir(parents=True, exist_ok=False)
    write(folder/'request.json', selected)
    # Marker precedes POST: uncertain createRun outcomes must not be retried blindly.
    write(folder/'create-issued.json', {'issued_utc': now().isoformat(), 'batch_id': selected['plan']['batch_id']})
    try:
        response = arm(ctx, 'pipelines/pl_ieso_m7_batch/createRun', 'post', selected['parameters'])
    except Exception:
        print('UNCERTAIN RUN CREATION. Inspect ADF Monitor and request.json; do not retry createRun.', file=sys.stderr)
        raise
    if not response.get('runId'):
        raise ValueError('Run response lacked runId. Inspect Monitor; do not retry.')
    write(folder/'run.json', {**ctx, **response, 'batch_id': selected['plan']['batch_id']})
    print(json.dumps(response, indent=2))


def inspect(preview_path, run_file, output):
    selected, receipt = read(preview_path), read(run_file)
    ctx = context()
    if ctx['subscription_id'] != receipt['subscription_id'] or receipt['batch_id'] != selected['plan']['batch_id']:
        raise ValueError('Run receipt, preview or subscription differs.')
    record = arm(ctx, 'pipelineruns/' + receipt['runId'])
    with table_client() as table:
        cursor = get_cursor(table)
        batch = dict(table.get_entity(CONTROL, 'batch_' + receipt['batch_id']))
    triggers = {x['name']:x['properties'].get('runtimeState') for x in arm(ctx,'triggers').get('value',[])}
    passed = (record.get('status') == 'Succeeded' and batch.get('Status') == 'succeeded' and
              batch.get('LastAdfRun') == receipt['runId'] and
              cursor['entity'] is not None and cursor['entity'].get('EndDate') == selected['plan']['end_date'] and
              cursor['entity'].get('BatchId') == receipt['batch_id'] and all(v == 'Stopped' for v in triggers.values()))
    result = {'verified_control_completion': passed, 'run': record, 'batch': batch, 'cursor': cursor,
              'trigger_states': triggers, 'note': 'Run Gold coverage SQL separately; control success is not a full entity roster audit.'}
    write(output, result)
    print(json.dumps({'verified_control_completion':passed, 'run_id':receipt['runId'],
                      'status':record.get('status'), 'cursor':cursor, 'trigger_states':triggers},indent=2,default=str))
    return 0 if passed else 2


def quality(start, end, output, location):
    from ieso_m85 import coverage_sql
    first,last = day(start),day(end)
    if not 0 <= (last-first).days <= 60:
        raise ValueError('Audit range must contain at most 61 dates.')
    sql = coverage_sql(start,end)
    quoted = location.replace("'", "''")
    sql += f"""\n-- Second result: selected pricing location. Expected counts: RT 288, DA 24 per day.
SELECT delivery_date,'rt_lmp' AS source,count(*) AS rows,
 count(DISTINCT struct(delivery_hour,interval)) AS slots,count_if(lmp IS NULL) AS null_prices
FROM ieso_dev.gold.fact_rt_lmp_5m
WHERE delivery_date BETWEEN DATE '{start}' AND DATE '{end}' AND pricing_location='{quoted}'
GROUP BY delivery_date
UNION ALL SELECT delivery_date,'da_lmp',count(*),count(DISTINCT delivery_hour),count_if(lmp IS NULL)
FROM ieso_dev.gold.fact_da_lmp_hourly
WHERE delivery_date BETWEEN DATE '{start}' AND DATE '{end}' AND pricing_location='{quoted}'
GROUP BY delivery_date ORDER BY delivery_date,source;
"""
    with Path(output).open('x',encoding='utf-8') as handle:
        handle.write(sql)
    print('Generated locally:',output)


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest='command',required=True)
    s=sub.add_parser('state');s.add_argument('--output',required=True)
    a=sub.add_parser('anchor');a.add_argument('--state',required=True);a.add_argument('--start',required=True);a.add_argument('--end',required=True);a.add_argument('--output',required=True);a.add_argument('--execute',action='store_true')
    v=sub.add_parser('preview');v.add_argument('--state',required=True);v.add_argument('--start',required=True);v.add_argument('--end',required=True);v.add_argument('--output',required=True)
    s=sub.add_parser('sources');s.add_argument('--preview',required=True);s.add_argument('--output',required=True);s.add_argument('--location',default='ABITIBISF-LT.AG_T1')
    r=sub.add_parser('run');r.add_argument('--preview',required=True);r.add_argument('--readiness',required=True);r.add_argument('--output',required=True);r.add_argument('--execute',action='store_true')
    i=sub.add_parser('inspect');i.add_argument('--preview',required=True);i.add_argument('--run-file',required=True);i.add_argument('--output',required=True)
    q=sub.add_parser('quality-sql');q.add_argument('--start',required=True);q.add_argument('--end',required=True);q.add_argument('--output',required=True);q.add_argument('--location',default='ABITIBISF-LT.AG_T1')
    args=p.parse_args(argv)
    try:
        if args.command=='state':state(args.output)
        elif args.command=='anchor':anchor(args.state,args.start,args.end,args.output,args.execute)
        elif args.command=='preview':preview(args.state,args.start,args.end,args.output)
        elif args.command=='sources':return sources(args.preview,args.output,args.location)
        elif args.command=='run':run(args.preview,args.readiness,args.output,args.execute)
        elif args.command=='inspect':return inspect(args.preview,args.run_file,args.output)
        elif args.command=='quality-sql':quality(args.start,args.end,args.output,args.location)
        return 0
    except (ValueError,OSError,subprocess.SubprocessError) as exc:
        print('STOP:',exc,file=sys.stderr);return 1
    except Exception as exc:
        print('STOP:',type(exc).__name__,'; inspect permissions or the saved evidence. No automatic retry.',file=sys.stderr);return 1


if __name__=='__main__':
    raise SystemExit(main())
