import os
import tempfile
import unittest
from unittest import mock

import ujson as json

from mpds_client.errors import APIError
from mpds_client.predict_MPDS import MPDSPredict, PredictionCache


NACL_POSCAR = """NaCl
 1.0
     0.0000000000000000    3.1760000000000001    3.1760000000000001
     3.1760000000000001    0.0000000000000000    3.1760000000000001
     3.1760000000000001    3.1760000000000001    0.0000000000000000
Na Cl
 1 1
Direct
  0.0000000000000000  0.0000000000000000  0.0000000000000000
  0.5000000000000000  0.5000000000000000  0.5000000000000000
"""


class MPDSPredictTest(unittest.TestCase):
    def test_get_prediction(self):
        """Predict the properties of a simple NaCl structure."""
        client = MPDSPredict()
        answer = client.get_prediction(NACL_POSCAR)

        self.assertEqual(answer["formula"], "NaCl")
        self.assertIn("z", answer["prediction"])

        for prop_id, prop_data in answer["prediction"].items():
            self.assertIn("value", prop_data)
            self.assertIn("mae", prop_data)
            self.assertIn("r2", prop_data)

    def test_invalid_structure(self):
        """Reject the garbage input with a proper API error."""
        client = MPDSPredict()
        with self.assertRaises(APIError) as ctx:
            client.get_prediction("this is not a crystal structure")

        self.assertEqual(ctx.exception.code, 400)

    def test_unreadable_answer_retried(self):
        """Retry the unreadable service answers, then fail."""
        client = MPDSPredict(chillouttime=0, max_retries=1, retry_backoff=0)
        response = mock.Mock()
        response.status = 200

        with mock.patch.object(
            client.network, "request", return_value=(response, b"not JSON")
        ) as request:
            with self.assertRaises(APIError) as ctx:
                client.get_prediction("any structure")

        self.assertIn("Unreadable data obtained", str(ctx.exception))
        self.assertEqual(request.call_count, 2)

    def test_malformed_answer_fails_fast(self):
        """Fail immediately when a well-formed answer carries no prediction."""
        client = MPDSPredict(chillouttime=0, max_retries=2, retry_backoff=0)
        response = mock.Mock()
        response.status = 200
        content = json.dumps({"formula": "NaCl"}).encode("utf-8")

        with mock.patch.object(
            client.network, "request", return_value=(response, content)
        ) as request:
            with self.assertRaises(APIError) as ctx:
                client.get_prediction("any structure")

        self.assertIn(
            "Response carries no prediction data", str(ctx.exception)
        )
        self.assertEqual(ctx.exception.code, 200)
        self.assertEqual(request.call_count, 1)

    def test_cached_prediction(self):
        """Serve the answer from the cache, without network requests."""
        struct = "a structure that would be rejected by the service"
        record = {"formula": "NaCl", "prediction": {"z": {"value": 1,
                                                          "mae": 0,
                                                          "r2": 0}}}

        with tempfile.TemporaryDirectory() as tmp_dir:
            cache_path = os.path.join(tmp_dir, "predictions.jsonl")

            with open(cache_path, "w") as f_cache:
                f_cache.write(json.dumps({
                    "key": MPDSPredict.structure_key(struct),
                    "record": record,
                }) + "\n")

            client = MPDSPredict(cache_path=cache_path)
            self.assertEqual(client.get_prediction(struct), record)

    def test_cache_tolerates_corruption(self):
        """Ignore the corrupt lines, let the last duplicate win."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            cache_path = os.path.join(tmp_dir, "predictions.jsonl")

            with open(cache_path, "w") as f_cache:
                f_cache.write("not a JSON line\n")
                f_cache.write('{"key": "k1", "record": {"formula": "A"}}\n')
                f_cache.write('{"key": "k1", "record": {"formula": "B"}}\n')

            cache = PredictionCache(cache_path)
            cache.load()

            self.assertIsNone(cache.get("missing"))
            self.assertEqual(cache.get("k1"), {"formula": "B"})

            cache.put("k2", {"formula": "C"})
            self.assertEqual(cache.get("k2"), {"formula": "C"})

            reloaded = PredictionCache(cache_path)
            reloaded.load()
            self.assertEqual(reloaded.get("k2"), {"formula": "C"})


if __name__ == "__main__":
    unittest.main()
