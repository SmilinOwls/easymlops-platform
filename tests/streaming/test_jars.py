import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "src", "streaming", "utils"))
import jars  # noqa: E402

ALL = """avro-1.11.1.jar flink-avro-1.17.1.jar flink-avro-confluent-registry-1.17.1.jar
flink-connector-kafka-1.17.1.jar flink-table-api-java-1.17.1.jar jackson-annotations-2.14.2.jar
jackson-core-2.14.2.jar jackson-databind-2.14.2.jar kafka-clients-3.4.0.jar kafka-connect-jdbc-10.6.4.jar
kafka-connect-json-schema-converter-7.5.0.jar kafka-schema-registry-7.5.0.jar
kafka-schema-registry-client-7.5.0.jar postgresql-42.4.3.jar""".split()


class Env:
    def __init__(self): self.added = []
    def add_jars(self, *j): self.added.extend(j)


class Tests(unittest.TestCase):
    def test_only_two_kafka_jars_selected(self):
        with tempfile.TemporaryDirectory() as d:
            for n in ALL:
                open(os.path.join(d, n), "w").close()
            env = Env()
            names = sorted(os.path.basename(j) for j in jars.add_kafka_jars(env, d))
            self.assertEqual(names, ["flink-connector-kafka-1.17.1.jar", "kafka-clients-3.4.0.jar"])
            self.assertEqual(len(env.added), 2)

    def test_missing_dir_is_noop(self):
        env = Env()
        self.assertEqual(jars.add_kafka_jars(env, "/không/tồn/tại"), [])
        self.assertEqual(env.added, [])


if __name__ == "__main__":
    unittest.main()
