MPDS platform Python API client
==========

[![DOI](https://zenodo.org/badge/96541702.svg)](https://doi.org/10.5281/zenodo.2557897)
[![PyPI](https://img.shields.io/pypi/v/mpds_client.svg?style=flat)](https://pypi.org/project/mpds_client)
[![FOSSA Status](https://app.fossa.com/api/projects/git%2Bgithub.com%2Fmpds-io%2Fmpds_client.svg?type=shield)](https://app.fossa.com/projects/git%2Bgithub.com%2Fmpds-io%2Fmpds_client?ref=badge_shield)

This Python library takes care of many aspects of the [MPDS platform API](http://developer.mpds.io), such as pagination, error handling, validation, proper data extraction and more. We encourage our users to adopt this library for their needs. This library follows the [standardization guideline](https://github.com/hackingmaterials/matminer) on data mining for materials science from LBNL, Berkeley, USA. Please, see the [developer docs](http://developer.mpds.io). To start using the MPDS platform API, login at the MPDS via [GitHub](https://mpds.io/github_oauth.html).

![MPDS API for Python](https://raw.githubusercontent.com/mpds-io/python-api-client/master/einstein_python_cc_by_40.png "MPDS API for Python")

## Predicting properties

Besides the data retrieval, the library provides access to the [MPDS ML prediction demo service](https://labs.mpds.io): given a crystal structure in POSCAR or CIF format, it returns the ML-predicted physical properties, such as the isothermal bulk modulus, heat capacity, or energy gap. The consumer is rate-limited and caches the answers, since the service is a free public demo. The `MPDSPredict` class documentation contains the list of the available properties and a usage example.

## License
[![FOSSA Status](https://app.fossa.com/api/projects/git%2Bgithub.com%2Fmpds-io%2Fmpds_client.svg?type=large)](https://app.fossa.com/projects/git%2Bgithub.com%2Fmpds-io%2Fmpds_client?ref=badge_large)
