# Copyright (c) QuantCo and pydiverse contributors 2026-2026
# SPDX-License-Identifier: BSD-3-Clause

from importlib.metadata import version

import pydiverse.pipedag as dag


def test_version():
    assert dag.__version__ == version("pydiverse-pipedag")
