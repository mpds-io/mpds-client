"""
Consumer of the MPDS ML properties prediction
web service, see https://labs.mpds.io
"""

import os
import re
import time
import hashlib
import logging

import httplib2
import ujson as json
from urllib.parse import urlencode

from .errors import APIError

__author__ = "Gumar Arutunyan <legendary.killtell@gmail.com>"
__copyright__ = "Copyright (c) 2026, Gumar Arutunyan"
__license__ = "MIT"


logger = logging.getLogger(__name__)


def _strip_html(text):
    """
    Remove the HTML markup, such as the subscripts
    in the chemical formulae, from a string
    """
    if not text:
        return ""
    return re.sub(r"<[^>]+>", "", text)


class PredictionCache(object):
    """
    A file-based cache for the predicted properties,
    keyed by the structure hash.

    The storage is an append-only JSONL file, one record per line,
    which keeps the writes cheap: duplicate keys (e.g. from the
    previous runs) are last-wins on load, and corrupt lines are
    silently ignored.
    """

    def __init__(self, path):
        """
        Prediction cache constructor

        Args:
            path: (str) JSONL file storing the cached records

        Returns: None
        """
        self.path = path
        self._data = {}

    def load(self):
        """
        (Re)load the cache from its file, if readable
        """
        try:
            with open(self.path) as f_cache:
                for line in f_cache:
                    line = line.strip()
                    if not line:
                        continue

                    try:
                        entry = json.loads(line)
                    except ValueError:
                        continue

                    if not isinstance(entry, dict):
                        continue

                    if "key" in entry and "record" in entry:
                        self._data[str(entry["key"])] = entry["record"]

        except OSError:
            self._data = {}

    def get(self, key):
        """
        Fetch a cached record
        """
        return self._data.get(key)

    def put(self, key, record):
        """
        Store a record in memory and append it to the cache file
        """
        self._data[key] = record

        try:
            os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
            with open(self.path, "a") as f_cache:
                f_cache.write(
                    json.dumps({"key": key, "record": record}) + "\n"
                )

        except OSError as ex:
            logger.warning("Could not persist the prediction cache: %s", ex)


class MPDSPredict(object):
    """
    A Python consumer of the MPDS ML prediction
    web service, see https://labs.mpds.io

    The service accepts a crystal structure in POSCAR or CIF format
    and replies with the ML-predicted physical properties:

    predictor = MPDSPredict()

    answer = predictor.get_prediction(poscar)

    print(answer["formula"])           # 'NaCl'
    print(answer["prediction"]["z"])  # {'value': .., 'mae': .., 'r2': ..}

    The property ids are:
        w  energy gap, eV
        z  isothermal bulk modulus, GPa
        y  enthalpy of formation, kJ mol-1
        x  heat capacity at constant pressure, J K-1 mol-1
        k  Seebeck coefficient, uV K-1
        m  temperature for congruent melting, K
        d  Debye temperature, K
        t  linear thermal expansion coefficient, K-1
        i  electrical conductivity, Ohm-1 m-1
        o  thermal conductivity, W m-1 K-1

    NB labs.mpds.io is a free public demo service, so the client
    rate-limits itself, retries the transient failures, and caches
    the answers by the structure hash.
    """

    endpoint = "https://labs.mpds.io/predict"
    max_retries = 2
    retry_backoff = 5  # delay before the first retry, doubling afterwards
    chillouttime = 1  # please, do not use values < 1, the server may burn out

    def __init__(
        self, endpoint=None, timeout=30, max_retries=None,
        retry_backoff=None, chillouttime=None, cache_path=None
    ):
        """
        MPDS predict service consumer constructor

        Args:
            endpoint: (str) Prediction service URL
            timeout: (float) Network timeout, seconds
            max_retries: (int) Number of retries for the transient
                failures
            retry_backoff: (float) Delay before the first retry,
                seconds, doubled for every next retry
            chillouttime: (float) Minimum interval between the
                requests, seconds
            cache_path: (str) JSONL file to cache the predictions,
                or None to disable caching

        Returns: None
        """
        self.endpoint = endpoint or self.endpoint
        self.timeout = timeout
        self.max_retries = (
            max_retries if max_retries is not None else self.max_retries
        )
        self.retry_backoff = (
            retry_backoff if retry_backoff is not None else self.retry_backoff
        )
        self.chillouttime = (
            chillouttime if chillouttime is not None else self.chillouttime
        )
        self._last_request_at = 0.0

        self.network = httplib2.Http(timeout=self.timeout)

        self.cache = PredictionCache(cache_path) if cache_path else None
        if self.cache is not None:
            self.cache.load()

    @staticmethod
    def structure_key(structure):
        """
        Calculate the cache key of a structure, i.e. the SHA-256
        hash of its textual representation

        Args:
            structure: (str) Crystal structure, POSCAR or CIF

        Returns: (str) Hexadecimal digest
        """
        return hashlib.sha256(structure.encode("utf-8")).hexdigest()

    def _chill(self):
        """
        Enforce the minimum interval between the requests
        """
        if self.chillouttime <= 0:
            return

        pause = self._last_request_at + self.chillouttime - time.monotonic()
        if pause > 0:
            time.sleep(pause)

        self._last_request_at = time.monotonic()

    def _error_message(self, content):
        """
        Extract the error message from the service answer,
        which is expected to be JSON like {"error": ".."}
        """
        try:
            answer = json.loads(content)
            if isinstance(answer, dict) and answer.get("error"):
                return answer["error"]

        except ValueError:
            pass

        if isinstance(content, bytes):
            content = content.decode("utf-8", "replace")

        return str(content)[:200]

    def _request(self, structure):
        """
        Post the structure to the predict endpoint once

        Returns:
            answer (dict) *or* None
            None *or* error (str)
            HTTP status code (int), 0 on the communication errors
            and unreadable answers, which the caller retries
        """
        try:
            response, content = self.network.request(
                uri=self.endpoint,
                method="POST",
                body=urlencode({"structure": structure}),
                headers={"Content-type": "application/x-www-form-urlencoded"},
            )

        except Exception as ex:
            return None, "Communication error: %s" % ex, 0

        if response.status != 200:
            return None, self._error_message(content), response.status

        try:
            answer = json.loads(content)
        except ValueError:
            return None, "Unreadable data obtained", 0

        if not isinstance(answer, dict) or not answer.get("prediction"):
            return None, "Response carries no prediction data", response.status

        return answer, None, response.status

    def get_prediction(self, structure):
        """
        Predict the physical properties of a crystal structure,
        serving the cached answer when available

        Args:
            structure: (str) Crystal structure, POSCAR or CIF

        Returns: (dict) The service answer, e.g.
            {
                "formula": "NaCl",
                "prediction": {
                    "z": {"value": .., "mae": .., "r2": ..},
                    ...
                },
                ...
            }
            NB the HTML markup is stripped from the formula

        Raises: APIError, when the service cannot be reached,
            or rejects the structure
        """
        key = self.structure_key(structure)

        if self.cache is not None:
            cached = self.cache.get(key)
            if cached is not None:
                return cached

        answer, error, code = None, None, 0

        for attempt in range(self.max_retries + 1):
            self._chill()

            answer, error, code = self._request(structure)

            if answer is not None:
                if isinstance(answer.get("formula"), str):
                    answer["formula"] = _strip_html(answer["formula"])

                if self.cache is not None:
                    self.cache.put(key, answer)

                return answer

            if code != 429 and 0 < code < 500:
                raise APIError(error, code)  # will not fix itself on retry

            if attempt < self.max_retries:
                delay = self.retry_backoff * 2 ** attempt
                logger.warning(
                    "Prediction attempt %s/%s failed (%s), retrying in %ss",
                    attempt + 1,
                    self.max_retries + 1,
                    error,
                    delay,
                )
                time.sleep(delay)

        raise APIError(error, code)
