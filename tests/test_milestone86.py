"""Offline checks for the single-run operator workflow. No Azure or IESO requests."""
from contextlib import nullcontext
from datetime import datetime, date, timezone
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'tools'))
sys.path.insert(0,str(ROOT/'functions/ieso_ingest'))
import ieso_m86 as op
import batches
from test_milestone7 import Table
from test_ingestion import report


class Clock(datetime):
    @classmethod
    def now(cls,tz=None):
        value=cls(2026,12,6,12,0,tzinfo=timezone.utc)
        return value.astimezone(tz) if tz else value.replace(tzinfo=None)


class OperationsTests(unittest.TestCase):
    def setUp(self):
        self.clock=patch.object(op,'datetime',Clock);self.clock.start();self.addCleanup(self.clock.stop)
        self.folder=tempfile.TemporaryDirectory();self.addCleanup(self.folder.cleanup)
        self.root=Path(self.folder.name)
        self.ctx={'subscription_id':'sub-test','subscription_name':'test'}

    def selected(self):
        params={'start_date':'auto','end_date':'','delivery_hour':0,'advance_cursor':True,
                'preview_only':False,'refresh_token':'b86_20261203_20261204','databricks_job_id':op.JOB}
        plan=batches.plan_window(params,'2026-12-02',date(2026,12,6))
        cursor={'entity':{'PartitionKey':'m7_control','RowKey':'cursor','EndDate':'2026-12-02','BatchId':''},'etag':'test-etag'}
        selected={'parameters':params,'plan':plan,'cursor':cursor,'subscription_id':'sub-test'}
        ready={'all_ready':True,'batch_id':plan['batch_id'],'finished_utc':op.now().isoformat(),
               'reports':[{'task_key':t['key']} for t in plan['tasks']]}
        return selected,ready

    def test_completed_dates_use_fixed_est_not_utc_midnight(self):
        class Early(Clock):
            @classmethod
            def now(cls,tz=None):
                value=cls(2026,12,5,4,59,tzinfo=timezone.utc)
                return value.astimezone(tz) if tz else value.replace(tzinfo=None)
        with patch.object(op,'datetime',Early),self.assertRaisesRegex(ValueError,'ended'):
            op.window('2026-12-03','2026-12-04')
        self.assertEqual(op.window('2026-12-03','2026-12-04'),(date(2026,12,3),date(2026,12,4)))

    def test_auto_preview_is_existing_planner_with_revision_day(self):
        saved={'subscription_id':'sub-test','cursor':{'entity':{'EndDate':'2026-12-02'},'etag':'x'}}
        src=self.root/'state.json';out=self.root/'preview.json';op.write(src,saved)
        with patch.object(op,'context') as cloud:
            op.preview(src,'2026-12-03','2026-12-04',out)
        cloud.assert_not_called()
        result=op.read(out)
        self.assertEqual((result['plan']['data_start_date'],result['plan']['end_date'],result['expected_reports']),
                         ('2026-12-02','2026-12-04',150))
        self.assertTrue(result['parameters']['advance_cursor'])

    def test_preview_refuses_the_wrong_cursor(self):
        src=self.root/'state.json';op.write(src,{'subscription_id':'sub-test','cursor':{'entity':{'EndDate':'2026-11-12'},'etag':'x'}})
        with self.assertRaisesRegex(ValueError,'approved window'):
            op.preview(src,'2026-12-03','2026-12-04',self.root/'preview.json')

    def test_anchor_preserves_old_cursor_and_uses_atomic_conditional_write(self):
        table=Table();table.create_entity({'PartitionKey':op.CONTROL,'RowKey':'cursor','EndDate':'2026-11-12','BatchId':'old'})
        old=op.get_cursor(table);src=self.root/'before.json';op.write(src,{**self.ctx,'cursor':old})
        with patch.object(op,'context',return_value=self.ctx),patch.object(op,'guards'), \
             patch.object(op,'table_client',return_value=nullcontext(table)), \
             patch.object(table,'submit_transaction',wraps=table.submit_transaction) as transaction:
            op.anchor(src,'2026-12-03','2026-12-04',self.root/'anchor.json',True)
        operations=transaction.call_args.args[0]
        self.assertEqual([x[0] for x in operations],['create','update'])
        self.assertEqual(operations[1][2]['etag'],'test-etag')
        self.assertEqual(json.loads(operations[0][1]['PreviousCursorJson']),old)
        self.assertEqual(table.get_entity(op.CONTROL,'cursor')['EndDate'],'2026-12-02')
        self.assertEqual(table.get_entity(op.CONTROL,'cursor')['BatchId'],'')

    def test_anchor_does_not_write_without_execute(self):
        table=Table();src=self.root/'before.json';op.write(src,{**self.ctx,'cursor':op.get_cursor(table)})
        with patch.object(op,'context',return_value=self.ctx),patch.object(op,'guards'), \
             patch.object(op,'table_client',return_value=nullcontext(table)), \
             patch.object(table,'submit_transaction') as transaction, self.assertRaises(ValueError):
            op.anchor(src,'2026-12-03','2026-12-04',self.root/'out.json',False)
        transaction.assert_not_called()

    def test_stale_cursor_or_receipt_cannot_be_overwritten(self):
        with self.assertRaises(ValueError):op.compare_cursor({'entity':None,'etag':None},{'entity':{},'etag':'changed'})
        receipt=self.root/'existing.json';op.write(receipt,{'preserve':True})
        with patch.object(op,'context') as cloud,self.assertRaises(ValueError):
            op.anchor('unused','2026-12-03','2026-12-04',receipt,True)
        cloud.assert_not_called()

    def test_anchor_never_rewinds_a_later_cursor(self):
        table=Table();table.create_entity({'PartitionKey':op.CONTROL,'RowKey':'cursor','EndDate':'2026-12-05'})
        src=self.root/'before.json';op.write(src,{**self.ctx,'cursor':op.get_cursor(table)})
        with patch.object(op,'context',return_value=self.ctx),patch.object(op,'guards'), \
             patch.object(op,'table_client',return_value=nullcontext(table)),self.assertRaisesRegex(ValueError,'rewind'):
            op.anchor(src,'2026-12-03','2026-12-04',self.root/'out.json',True)

    def test_readiness_must_be_fresh_complete_and_exact(self):
        selected,ready=self.selected();op.check_ready(selected,ready)
        ready['reports'][-1]=ready['reports'][0]
        with self.assertRaises(ValueError):op.check_ready(selected,ready)
        _,ready=self.selected();ready['finished_utc']='2026-12-05T00:00:00+00:00'
        with self.assertRaisesRegex(ValueError,'six hours'):op.check_ready(selected,ready)

    def test_run_requires_execute_before_any_cloud_call(self):
        with patch.object(op,'context') as cloud,self.assertRaises(ValueError):
            op.run('unused','unused',self.root/'run',False)
        cloud.assert_not_called()

    def test_uncertain_submission_is_recorded_and_never_retried(self):
        selected,ready=self.selected();p=self.root/'preview.json';r=self.root/'ready.json';op.write(p,selected);op.write(r,ready)
        table=Table();table.create_entity(selected['cursor']['entity'])
        with patch.object(op,'context',return_value=self.ctx),patch.object(op,'guards'), \
             patch.object(op,'table_client',return_value=nullcontext(table)), \
             patch.object(op,'arm',side_effect=TimeoutError('uncertain')) as arm,self.assertRaises(TimeoutError):
            op.run(p,r,self.root/'run',True)
        self.assertEqual(arm.call_count,1)
        self.assertTrue((self.root/'run/create-issued.json').exists())

    def test_changed_run_parameters_are_rejected_before_submission(self):
        selected,ready=self.selected();selected['parameters']['advance_cursor']=False
        p=self.root/'preview.json';r=self.root/'ready.json';op.write(p,selected);op.write(r,ready)
        table=Table();table.create_entity(selected['cursor']['entity'])
        with patch.object(op,'context',return_value=self.ctx),patch.object(op,'guards'), \
             patch.object(op,'table_client',return_value=nullcontext(table)),patch.object(op,'arm') as arm,self.assertRaises(ValueError):
            op.run(p,r,self.root/'run',True)
        arm.assert_not_called()

    def test_source_check_rejects_partial_realtime_report(self):
        delivery=date(2026,11,1)
        full=report([f'1,{i},TEST.A,10,0,0' for i in range(1,13)])
        self.assertEqual(op.validate_source('rt_lmp',full,delivery,1,location='TEST.A')['slots_per_entity'],12)
        with self.assertRaisesRegex(ValueError,'Incomplete'):
            op.validate_source('rt_lmp',report(),delivery,1,location='TEST-LT.AG')

    def test_quality_sql_quotes_location_and_includes_missing_dates(self):
        output=self.root/'quality.sql'
        op.quality('2026-12-02','2026-12-04',output,"A'; DROP TABLE x; --")
        text=output.read_text()
        self.assertIn('CROSS JOIN sources',text)
        self.assertIn("pricing_location='A''; DROP TABLE x; --'",text)
