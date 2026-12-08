"""register_package_jars: resolved package JARs must reach executor class loaders (GKE B2, 2026-12-08)."""
import unittest

from storage.spark import register_package_jars


class FakeConf:
    def __init__(self, values):
        self.values = values

    def get(self, key, default=None):
        return self.values.get(key, default)


class FakeContext:
    def __init__(self, values):
        self.conf = FakeConf(values)
        self.jars = []

    def getConf(self):
        return self.conf

    def addJar(self, path):
        self.jars.append(path)


class RegisterPackageJarsTests(unittest.TestCase):
    def test_package_jars_shipped_only_as_files_are_added_as_jars(self):
        context = FakeContext({
            'spark.jars': 'file:/opt/m04-commit.jar',
            'spark.submit.pyFiles': ','.join((
                'file:/opt/ivy/jars/org.apache.spark_spark-sql-kafka-0-10_2.13-4.1.3.jar',
                'file:/opt/ivy/jars/org.apache.kafka_kafka-clients-3.9.1.jar',
                'file:/opt/m04-commit.jar',
                'file:/opt/app/helpers.py')),
        })
        added = register_package_jars(context)
        self.assertEqual(added, ['file:/opt/ivy/jars/org.apache.spark_spark-sql-kafka-0-10_2.13-4.1.3.jar',
                                 'file:/opt/ivy/jars/org.apache.kafka_kafka-clients-3.9.1.jar'])
        self.assertEqual(context.jars, added)  # the bridge is not added twice; .py files are not JARs

    def test_no_packages_is_a_no_op(self):
        context = FakeContext({'spark.jars': 'file:/opt/m04-commit.jar'})
        self.assertEqual(register_package_jars(context), [])
        self.assertEqual(context.jars, [])


if __name__ == '__main__':
    unittest.main()
