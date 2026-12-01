"""Read-only Batch 8.5 snapshots and offline deployment comparisons. Never starts jobs."""
import argparse
from datetime import date
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from urllib.request import Request, build_opener, HTTPRedirectHandler
from urllib.error import HTTPError, URLError

BASELINE = 'a94b5fa274b184a939c8fd346cf8890bfffb8eaf'
RG = 'ieso_development'
FACTORY = 'adf-ieso-dev-024ed7af'
APP = 'func-ieso-ingest-dev-024ed7af'
PIPELINES = ('pl_ieso_m7_batch', 'pl_ieso_m7_execute', 'pl_ieso_m7_report')
FUNCTION_FILES = ('batches.py', 'collector.py', 'events.py', 'function_app.py', 'host.json',
                  'hourly.py', 'publisher.py', 'requirements.txt', 'totals.py')


def run_json(args):
    process = subprocess.run(args, capture_output=True, text=True, timeout=60)
    if process.returncode:
        raise ValueError('Read-only CLI command failed: ' + ' '.join(args[:3]) + '; use the existing signed-in session.')
    return json.loads(process.stdout)


def write_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, default=str) + '\n', encoding='utf-8')


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def snapshot(output):
    if output.exists():
        raise ValueError('Choose a new output directory so earlier evidence is preserved.')
    account = run_json(['az', 'account', 'show', '--output', 'json'])
    root = ('https://management.azure.com/subscriptions/' + account['id'] +
            '/resourceGroups/' + RG + '/providers/')
    write_json(output / 'account.json', {k: account.get(k) for k in ('id', 'name', 'tenantId')})
    def arm(path, version):
        return run_json(['az', 'rest', '--method', 'get', '--url', root + path + '?api-version=' + version,
                         '--output', 'json'])
    for name in PIPELINES:
        value = arm('Microsoft.DataFactory/factories/' + FACTORY + '/pipelines/' + name, '2018-06-01')
        write_json(output / 'adf' / (name + '.json'), value)
    triggers = arm('Microsoft.DataFactory/factories/' + FACTORY + '/triggers', '2018-06-01')
    write_json(output / 'triggers.json', triggers)
    app = arm('Microsoft.Web/sites/' + APP, '2022-03-01')
    # Save metadata only. No app settings, connection strings or publishing credentials.
    write_json(output / 'function-resource.json', app)
    hosts = app.get('properties', {}).get('enabledHostNames', [])
    scm = next((h for h in hosts if '.scm.' in h and h.endswith('.azurewebsites.net')), None)
    result = {'source_snapshot_complete': False, 'files': [], 'error': None}
    try:
        if not scm:
            raise ValueError('SCM hostname is not available in the Function resource metadata.')
        token = run_json(['az', 'account', 'get-access-token', '--resource', 'https://management.azure.com/',
                          '--output', 'json'])['accessToken']
        opener = build_opener(NoRedirect())
        for name in FUNCTION_FILES:
            request = Request('https://' + scm + '/api/vfs/site/wwwroot/' + name,
                              headers={'Authorization': 'Bearer ' + token}, method='GET')
            with opener.open(request, timeout=20) as response:
                content = response.read(2_000_001)
                if len(content) > 2_000_000:
                    raise ValueError('Unexpected source file size; source snapshot stopped.')
                content.decode('utf-8-sig')
            path = output / 'functions' / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            result['files'].append(name)
        result['source_snapshot_complete'] = True
    except HTTPError as exc:
        result['error'] = 'SCM source read returned HTTP ' + str(exc.code) + '; deployment parity remains unverified.'
    except (URLError, TimeoutError, UnicodeError, ValueError) as exc:
        result['error'] = 'SCM source read unavailable (' + type(exc).__name__ + '); deployment parity remains unverified.'
    write_json(output / 'source-read-status.json', result)
    print(json.dumps({'output': str(output), **result}, indent=2))
    return 0 if result['source_snapshot_complete'] else 2


def normalized(content):
    return content.decode('utf-8-sig').replace('\r\n', '\n').rstrip('\n')


def compare(folder, repo, ref):
    results = []
    def original(path):
        process = subprocess.run(['git', '-C', str(repo), 'show', ref + ':' + path], capture_output=True)
        if process.returncode:
            raise ValueError('Cannot read baseline Git file ' + path)
        return process.stdout
    for name in PIPELINES:
        path = folder / 'adf' / (name + '.json')
        if not path.is_file():
            results.append({'file': str(path), 'match': False, 'reason': 'missing snapshot'})
            continue
        actual = json.loads(path.read_text(encoding='utf-8-sig'))['properties']
        expected = json.loads(original('adf/pipeline/' + name + '.json'))['properties']
        # Service adds publication metadata; compare all repository-owned properties.
        different = [key for key in expected if actual.get(key) != expected[key]]
        extras = sorted(set(actual) - set(expected) - {'lastPublishTime', 'lastCommitId'})
        results.append({'file': name, 'match': not different and not extras,
                        'different_properties': different, 'extra_properties_to_review': extras})
    for name in FUNCTION_FILES:
        path = folder / 'functions' / name
        ok = path.is_file() and normalized(path.read_bytes()) == normalized(original('functions/ieso_ingest/' + name))
        results.append({'file': name, 'match': ok, 'reason': '' if ok else 'missing or different live source'})
    result = {'ref': ref, 'all_match': all(row['match'] for row in results), 'results': results}
    write_json(folder / 'parity.json', result)
    print(json.dumps(result, indent=2))
    return 0 if result['all_match'] else 1


def coverage_sql(start, end):
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if first.isoformat() != start or last.isoformat() != end or not 0 <= (last-first).days <= 60:
        raise ValueError('Use an ordered YYYY-MM-DD range of at most 61 dates.')
    # Per-entity minimums are diagnostics, not an inferred IESO entity roster.
    return f"""-- Read-only audit. Uses IESO delivery dates (fixed EST), not collection dates.
-- Time coverage does not prove coverage of every expected pricing location/facility.
WITH days AS (SELECT explode(sequence(DATE '{start}', DATE '{end}', INTERVAL 1 DAY)) AS day),
sources AS (SELECT 'rt_lmp' AS source, 288 AS expected UNION ALL SELECT 'rt_totals',288
 UNION ALL SELECT 'da_lmp',24 UNION ALL SELECT 'generator',24),
base AS (
 SELECT delivery_date AS day, 'rt_lmp' AS source, pricing_location AS entity,
  cast(delivery_hour AS STRING)||':'||cast(interval AS STRING) AS slot,
  lmp IS NOT NULL AS usable FROM ieso_dev.gold.fact_rt_lmp_5m
 WHERE delivery_date BETWEEN DATE '{start}' AND DATE '{end}'
 UNION ALL SELECT delivery_date,'rt_totals','ONTARIO',
  cast(delivery_hour AS STRING)||':'||cast(interval AS STRING),ontario_demand IS NOT NULL
 FROM ieso_dev.gold.fact_ontario_demand_5m WHERE delivery_date BETWEEN DATE '{start}' AND DATE '{end}'
 UNION ALL SELECT delivery_date,'da_lmp',pricing_location,cast(delivery_hour AS STRING),lmp IS NOT NULL
 FROM ieso_dev.gold.fact_da_lmp_hourly WHERE delivery_date BETWEEN DATE '{start}' AND DATE '{end}'
 UNION ALL SELECT delivery_date,'generator',generator_name,cast(delivery_hour AS STRING),output_mw IS NOT NULL
 FROM ieso_dev.gold.fact_generator_hourly WHERE delivery_date BETWEEN DATE '{start}' AND DATE '{end}'
), entities AS (SELECT day,source,entity,count(DISTINCT CASE WHEN usable THEN slot END) AS slots
 FROM base GROUP BY day,source,entity), minimums AS (
 SELECT day,source,min(slots) AS minimum_entity_slots,max(slots) AS maximum_entity_slots
 FROM entities GROUP BY day,source), counts AS (
 SELECT day,source,count(*) AS rows,count(DISTINCT entity) AS entities,
 count(DISTINCT CASE WHEN usable THEN slot END) AS slots,
 count_if(NOT usable) AS null_measurements,count(DISTINCT struct(entity,slot)) AS unique_keys
 FROM base GROUP BY day,source)
SELECT d.day AS delivery_date,s.source,s.expected AS expected_slots,
 coalesce(c.rows,0) AS observation_rows,coalesce(c.entities,0) AS observed_entities,
 coalesce(c.slots,0) AS usable_time_slots,s.expected-coalesce(c.slots,0) AS missing_time_slots,
 m.minimum_entity_slots,m.maximum_entity_slots,c.null_measurements,
 coalesce(c.rows-c.unique_keys,0) AS duplicate_keys,
 CASE WHEN coalesce(c.slots,0)<s.expected THEN 'GAP'
 ELSE 'TIME COVERED - REVIEW ENTITY COVERAGE' END AS review_status
FROM days d CROSS JOIN sources s LEFT JOIN counts c ON d.day=c.day AND s.source=c.source
LEFT JOIN minimums m ON d.day=m.day AND s.source=m.source ORDER BY d.day,s.source;
"""


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    snap = sub.add_parser('snapshot', help='Read Azure metadata/source using existing Azure CLI session; never logs in.')
    snap.add_argument('--output', type=Path, required=True)
    comp = sub.add_parser('compare', help='Compare a downloaded snapshot to a Git commit locally.')
    comp.add_argument('--snapshot', type=Path, required=True)
    comp.add_argument('--repo', type=Path, default=Path(__file__).resolve().parents[1])
    comp.add_argument('--ref', default=BASELINE)
    sql = sub.add_parser('coverage-sql', help='Generate SQL locally; does not connect to Databricks.')
    sql.add_argument('--start', required=True)
    sql.add_argument('--end', required=True)
    sql.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == 'snapshot':
            return snapshot(args.output)
        if args.command == 'compare':
            return compare(args.snapshot, args.repo, args.ref)
        text = coverage_sql(args.start, args.end)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text, encoding='utf-8')
        print('Generated locally: ' + str(args.output) + '; no cloud actions.')
        return 0
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        print('STOP: ' + str(exc), file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
