import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


class Draft(unittest.TestCase):
    def setUp(self):
        self.rows = []
        for case, viewers, posts in [('small',2,2),('medium',10,10),('large',50,20),('churn',50,10),('stalled',49,20)]:
            for mode in ('disabled','local','otlp'):
                for rep in range(3):
                    self.rows.append(dict(revision='a'*40,name=case,mode=mode,rep=rep,n=viewers*posts,offered=posts,accepted=posts,missed=0,drain_deliveries=0,errors=[],pressure='confirmed',slow_send_timeouts=1,max_wait_seconds=2,p50=1,p95=2,p99=3,cpu=1,rss=1,pool=dict(streams=0,producers=0,frames=0,bytes=0),metrics={'chat.patch.size kind=timeline':dict(n=1,sum=100)}))
        self.report=dict(revision='a'*40,packages={name:dict(version='0.1.0-preview.1',sha256='b'*64) for name in ('seda-web','seda-path','seda-macros','seda-writer')})

    def generate(self):
        with tempfile.TemporaryDirectory() as tmp:
            report=Path(tmp)/'report.json'
            report.write_text(json.dumps(self.report))
            data=Path(tmp)/'rows'
            data.write_text('\n'.join(map(json.dumps,self.rows)))
            return subprocess.run([sys.executable,Path(__file__).with_name('draft.py'),report,data],capture_output=True,text=True)

    def test_loss_is_visible(self):
        self.rows[-1].update(n=931,missed=49,pressure='inconclusive')
        result=self.generate()
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertIn('Do not publish',result.stdout)
        self.assertIn('2891 | 49 |',result.stdout)
        self.assertIn('8 of nine',result.stdout)
        self.assertIn('Staging checksums',result.stdout)

    def test_invalid_input_never_leaves_partial_notes(self):
        for changes in (dict(missed=49),dict(errors=[500]),dict(rep=1),dict(incomplete='timeout'),dict(revision='c'*40),dict(metrics={}),dict(p99=float('nan')),dict(p95=-1),dict(p50=True),dict(metrics={'chat.patch.size kind=timeline':dict(n=0,sum=1)})):
            with self.subTest(changes=changes):
                original=self.rows[-1]
                self.rows[-1]=original|changes
                result=self.generate()
                self.assertNotEqual(result.returncode,0)
                self.assertEqual(result.stdout,'')
                self.rows[-1]=original

    def test_missing_fields(self):
        for field in ('revision','p99','metrics','accepted','pressure'):
            with self.subTest(field=field):
                value=self.rows[-1].pop(field)
                result=self.generate()
                self.assertNotEqual(result.returncode,0)
                self.assertEqual(result.stdout,'')
                self.rows[-1][field]=value

    def test_wrong_report_revision(self):
        self.report['revision']='c'*40
        result=self.generate()
        self.assertNotEqual(result.returncode,0)
        self.assertEqual(result.stdout,'')

    def test_invalid_last_checksum(self):
        self.report['packages']['seda-writer'].pop('sha256')
        result=self.generate()
        self.assertNotEqual(result.returncode,0)
        self.assertEqual(result.stdout,'')

    def test_complete_draft(self):
        result=self.generate()
        self.assertEqual(result.returncode,0,result.stderr)
        self.assertIn('9 of nine',result.stdout)
        self.assertNotIn('Do not publish',result.stdout)
