"""Offline regression checks for grouped publication and deployment audit guards."""
import copy
import json
import logging
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'functions/ieso_ingest'))
sys.path.insert(0, str(ROOT / 'tools'))
import batches
import publisher as p
import ieso_m85 as audit
import test_publisher as fixtures
from test_ingestion import report
from test_milestone7 import Table


class GroupPublicationTests(unittest.TestCase):
    def setUp(self):
        self.table = fixtures.FakeTable()
        self.archive = fixtures.Archive()
        self.sender = fixtures.Sender()
        helper = fixtures.PublisherTests()
        helper.table, helper.archive = self.table, self.archive
        self.rid, self.row = helper.lmp()
        self.state = p.PublicationRecords(self.table)
        logs = patch.object(logging, 'exception')
        logs.start()
        self.addCleanup(logs.stop)

    def call(self, size=1):
        return p.publish_many({'source': 'rt_lmp', 'report_id': self.rid, 'batch_size': size},
                              self.archive, self.state, lambda _: self.sender,
                              fixtures.NAMESPACE, p.DEFAULT_TOPICS['rt_lmp'], 'adf-test')

    def test_multiple_chunks_have_independent_acknowledged_cursors_and_audits(self):
        value, code = self.call()
        self.assertEqual((code, value['complete'], value['chunks_attempted']), (200, True, 2))
        self.assertEqual(value['invocation_acknowledged_count'], 2)
        self.assertEqual(self.state.get('rt_lmp', self.rid)['EventPublishCursor'], 2)
        attempts = [self.table.get_entity(*k) for k in self.table.rows if k[0].startswith('publish_')]
        self.assertEqual(sorted(v['PublishedCount'] for v in attempts), [1,2])
        again, _ = self.call()
        self.assertEqual(again['invocation_acknowledged_count'], 0)
        self.assertEqual(len(self.sender.sent), 2)

    def test_later_partial_failure_keeps_saved_chunk_and_retry_ids(self):
        original = self.sender.send
        calls = []
        def send(batch, deadline):
            calls.append(copy.deepcopy(batch))
            if len(calls) == 2:
                raise p.DeliveryError('partial acknowledgement', 1)
            return original(batch, deadline)
        with patch.object(self.sender, 'send', side_effect=send):
            value, code = self.call()
            self.assertEqual((code, value['complete'], value['chunks_attempted']), (502, False, 2))
            self.assertEqual(self.state.get('rt_lmp', self.rid)['EventPublishCursor'], 1)
            value, code = self.call()
        self.assertEqual((code, value['complete']), (200, True))
        self.assertEqual(calls[1][0][1]['report_event_id'], calls[2][0][1]['report_event_id'])
        self.assertNotEqual(calls[0][0][1]['report_event_id'], calls[2][0][1]['report_event_id'])

    def test_one_shared_deadline_stops_before_starting_another_chunk(self):
        clock = [1000.0]
        deadlines = []
        original = self.sender.send
        def send(batch, deadline):
            deadlines.append(deadline)
            clock[0] += 20
            return original(batch, deadline)
        with patch.object(p.time, 'monotonic', side_effect=lambda: clock[0]), patch.object(self.sender, 'send', side_effect=send):
            value, code = self.call()
        self.assertEqual((code, value['complete'], value['chunks_attempted']), (200, False, 1))
        self.assertTrue(value['budget_exhausted'])
        self.assertEqual(deadlines, [1110.0])
        self.assertEqual(self.state.table.get_entity('rt_lmp_v1', self.rid)['EventPublishCursor'], 1)
        self.assertEqual(self.state.table.get_entity('rt_lmp_v1', self.rid)['EventPublishLeaseOwner'], '')

    def test_every_chunk_receives_the_same_absolute_deadline(self):
        deadlines = []
        original = self.sender.send
        def send(batch, deadline):
            deadlines.append(deadline)
            return original(batch, deadline)
        with patch.object(self.sender, 'send', side_effect=send):
            self.call()
        self.assertEqual(len(deadlines), 2)
        self.assertEqual(deadlines[0], deadlines[1])

    def test_control_and_client_setup_time_consumes_the_same_budget(self):
        with patch.object(p.time, 'monotonic', return_value=1020.0):
            value, code = p.publish_many({'source':'rt_lmp','report_id':self.rid,'batch_size':1},
                self.archive, self.state, lambda _: self.sender, fixtures.NAMESPACE,
                p.DEFAULT_TOPICS['rt_lmp'], 'adf-test', shared_deadline=1110.0)
        self.assertEqual((code,value['complete'],value['chunks_attempted']),(200,False,0))
        self.assertTrue(value['budget_exhausted'])
        self.assertFalse(self.sender.sent)

    def test_live_lease_returns_busy_after_one_attempt(self):
        self.state.patch(self.state.get('rt_lmp', self.rid), EventPublishLeaseOwner='other',
                         EventPublishLeaseUntilUtc='2999-01-01T00:00:00+00:00')
        value, code = self.call()
        self.assertEqual((code, value['status'], value['chunks_attempted']), (200, 'busy', 1))
        self.assertFalse(self.sender.sent)

    def test_attempt_audit_failure_stops_even_if_cursor_was_saved(self):
        original = self.table.update_entity
        def update(entity, **kwargs):
            if entity['PartitionKey'].startswith('publish_'):
                raise RuntimeError('audit failure')
            return original(entity, **kwargs)
        with patch.object(self.table, 'update_entity', side_effect=update):
            value, code = self.call()
        self.assertEqual((code, value['complete'], value['chunks_attempted']), (500, False, 1))
        self.assertEqual(self.state.get('rt_lmp', self.rid)['EventPublishCursor'], 1)

    def test_hard_chunk_cap_does_not_claim_complete(self):
        helper = fixtures.PublisherTests()
        helper.table, helper.archive = self.table, self.archive
        content = report([f'1,1,LOCATION_{i:03},1,0,0' for i in range(17)])
        self.rid, _ = helper.lmp(content)
        value, code = self.call()
        self.assertEqual((code, value['chunks_attempted'], value['complete']), (200, 16, False))
        self.assertEqual(self.state.get('rt_lmp', self.rid)['EventPublishCursor'], 16)


class BatchRoutingTests(unittest.TestCase):
    def test_task_is_marked_published_only_after_group_completion(self):
        table = Table()
        plan = batches.plan_window({'start_date': '2026-11-12', 'delivery_hour': 1})
        task = next(t for t in plan['tasks'] if t['source'] == 'rt_lmp')
        table.create_entity({'PartitionKey': plan['batch_id'], 'RowKey': task['key'], 'Published': False,
                             'DetailsJson': json.dumps({'record': {'RowKey': 'a'*64}})})
        env = {'IESO_PUBLISH_ENABLED': 'true', 'IESO_EVENTHUB_NAMESPACE': fixtures.NAMESPACE}
        with patch.dict('os.environ', env):
            for complete, code in ((False,200), (False,502), (True,200)):
                with patch.object(p, 'publish_many', return_value=({'complete':complete}, code)):
                    value, actual = batches.publish_report(table, None, plan, task, None, 'adf', grouped=True)
                self.assertEqual(actual, code)
                self.assertEqual(table.get_entity(plan['batch_id'], task['key'])['Published'], complete and code==200)

    def test_old_publish_action_remains_single_chunk(self):
        table = Table()
        plan = batches.plan_window({'start_date': '2026-11-12', 'delivery_hour': 1})
        task = plan['tasks'][0]
        table.create_entity({'PartitionKey': plan['batch_id'], 'RowKey': task['key'], 'Published':False,
                             'DetailsJson': json.dumps({'record': {'RowKey': 'a'*64}})})
        with patch.dict('os.environ', {'IESO_PUBLISH_ENABLED':'true', 'IESO_EVENTHUB_NAMESPACE':fixtures.NAMESPACE}), \
             patch.object(p,'publish',return_value=({'complete':False},200)) as single, \
             patch.object(p,'publish_many') as group:
            batches.publish_report(table,None,plan,task,None,'adf')
        self.assertEqual(single.call_count,1)
        group.assert_not_called()


class AuditTests(unittest.TestCase):
    def test_sql_requires_valid_bounded_dates_and_reports_missing_days(self):
        sql = audit.coverage_sql('2026-11-02','2026-11-23')
        self.assertIn('CROSS JOIN sources', sql)
        self.assertIn('minimum_entity_slots', sql)
        self.assertIn('TIME COVERED - REVIEW ENTITY COVERAGE', sql)
        for start,end in [('2026-11-23','2026-11-02'),('2026-01-01','2026-11-23'),("2026-11-02';DROP TABLE x;--",'2026-11-23')]:
            with self.assertRaises(ValueError):
                audit.coverage_sql(start,end)

    def test_snapshot_refuses_to_overwrite_existing_evidence(self):
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(ValueError), patch.object(audit,'run_json') as run:
                audit.snapshot(Path(folder))
            run.assert_not_called()

    def test_pipeline_calls_group_action_without_automatic_retries(self):
        pipeline = json.loads((ROOT/'adf/pipeline/pl_ieso_m7_report.json').read_text())
        children = pipeline['properties']['activities'][1]['typeProperties']['activities']
        group = children[0]
        self.assertEqual(group['name'],'publish_group')
        self.assertIn('publish_group',group['typeProperties']['body']['value'])
        self.assertEqual(group['policy']['retry'],0)
        self.assertEqual(children[1]['dependsOn'][0]['dependencyConditions'],['Completed'])
        self.assertEqual(pipeline['properties']['activities'][2]['typeProperties']['ifFalseActivities'][0]['type'],'Fail')
