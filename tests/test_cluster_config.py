"""Static architecture checks. Run with PyYAML installed on a test machine."""
import pathlib
import unittest
try:
    import yaml
except ImportError:
    yaml = None

@unittest.skipIf(yaml is None, 'PyYAML is needed for static Compose checks')
class ClusterConfigTests(unittest.TestCase):
    def setUp(self):
        root = pathlib.Path(__file__).resolve().parents[1]
        self.local = yaml.safe_load((root / 'compose.yaml').read_text())
        self.cluster = yaml.safe_load((root / 'compose.cluster.yaml').read_text())
        self.services = self.cluster['services']

    def test_isolation(self):
        self.assertNotEqual(self.local['name'], self.cluster['name'])
        self.assertEqual(len({self.services[n]['volumes'][0] for n in ('kafka','kafka2','kafka3')}), 3)

    def test_quorum(self):
        envs = [self.services[n]['environment'] for n in ('kafka','kafka2','kafka3')]
        self.assertEqual({e['KAFKA_NODE_ID'] for e in envs}, {1,2,3})
        self.assertEqual(len({e['CLUSTER_ID'] for e in envs}), 1)
        self.assertEqual(len({e['KAFKA_CONTROLLER_QUORUM_VOTERS'] for e in envs}), 1)
        self.assertTrue(all(e['KAFKA_MIN_INSYNC_REPLICAS']==2 for e in envs))

    def test_spark(self):
        self.assertEqual(self.services['spark']['environment']['SPARK_MASTER_URL'], 'spark://spark-master:7077')
        for name in ('spark-worker-1','spark-worker-2'):
            self.assertIn('spark://spark-master:7077', self.services[name]['command'])
            self.assertIn('spark-checkpoints:/opt/lab/checkpoints', self.services[name]['volumes'])
