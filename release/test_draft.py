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
                    self.rows.append(dict(name=case,mode=mode,rep=rep,n=viewers*posts,offered=posts,missed=0,errors=[],pressure='confirmed',p50=1,p95=2,p99=3,cpu=1,rss=1,pool=dict(streams=0,producers=0,frames=0,bytes=0),metrics={'chat.patch.size kind=timeline':dict(n=1,sum=100)}))

    def generate(self):
        with tempfile.TemporaryDirectory() as tmp:
            report=Path(tmp)/'report.json'
            report.write_text(json.dumps(dict(revision='a'*40,packages={'seda-web':dict(version='preview',sha256='b'*64)})))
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
        for changes in (dict(missed=49),dict(errors=[500]),dict(rep=1),dict(incomplete='timeout')):
            with self.subTest(changes=changes):
                original=self.rows[-1]
                self.rows[-1]=original|changes
                result=self.generate()
                self.assertNotEqual(result.returncode,0)
                self.assertEqual(result.stdout,'')
                self.rows[-1]=original
