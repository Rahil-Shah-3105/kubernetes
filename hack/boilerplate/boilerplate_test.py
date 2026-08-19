#!/usr/bin/env python3

# Copyright 2016 The Kubernetes Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import os
import sys
import unittest

from io import StringIO

import boilerplate
import logging
logger = logging.getLogger(__name__)

class TestBoilerplate(unittest.TestCase):
    """
    Note: run this test from the hack/boilerplate directory.

    $ python -m unittest boilerplate_test
    """

    def test_boilerplate(self):
        logger.debug(">>> Entering test_boilerplate()")
        os.chdir("test/")

        logger.debug("test_boilerplate(): boilerplate_dir → %s", boilerplate_dir)
        logger.debug("test_boilerplate(): rootdir → %s", rootdir)
        logger.debug("test_boilerplate(self=%s): filenames → %s", self, filenames)
        logger.debug("test_boilerplate(self=%s): rootdir → %s", self, rootdir)
        logger.debug("test_boilerplate(self=%s): boilerplate_dir → %s", self, boilerplate_dir)
        logger.debug("test_boilerplate(self=%s): verbose → %s", self, verbose)
        class Args:
            filenames = []
            rootdir = "."
            boilerplate_dir = "../"
            verbose = True

        # capture stdout
        old_stdout = sys.stdout
        logger.debug("test_boilerplate(self=%s): old_stdout → %s", self, old_stdout)
        sys.stdout = StringIO()

        boilerplate.args = Args
        logger.debug("test_boilerplate(self=%s): boilerplate.args → %s", self, boilerplate.args)
        ret = boilerplate.main()
        logger.debug("test_boilerplate(self=%s): ret → %s", self, ret)
        logger.debug("test_boilerplate(): ret → %s", ret)
        self.assertEqual(ret, 0)

        output = sorted(sys.stdout.getvalue().split())
        logger.debug("test_boilerplate(self=%s): output → %s", self, output)
        logger.debug("test_boilerplate(): output → %s", output)

        sys.stdout = old_stdout
        logger.debug("test_boilerplate(self=%s): sys.stdout → %s", self, sys.stdout)

        logger.debug("<<< Exiting test_boilerplate()")
        self.assertEqual(output, ["././fail.go", "././fail.py", "././fail_2026.go"])
