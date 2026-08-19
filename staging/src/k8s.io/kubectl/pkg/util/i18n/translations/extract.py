#!/usr/bin/env python3

# Copyright 2017 The Kubernetes Authors.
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

"""Extract strings from command files and externalize into translation files.
Expects to be run from the root directory of the repository.

Usage:
   extract.py pkg/kubectl/cmd/apply.go

"""
import fileinput
import sys
import re
import logging
logger = logging.getLogger(__name__)

class MatchHandler(object):
    """ Simple holder for a regular expression and a function
    to run if that regular expression matches a line.
    The function should expect (re.match, file, linenumber) as parameters
    """
    def __init__(self, regex, replace_fn):
        logger.debug(">>> Entering __init__(regex=%s,replace_fn=%s)", regex, replace_fn)
        self.regex = re.compile(regex)
        logger.debug("__init__(regex=%s,replace_fn=%s): self.regex → %s", regex, replace_fn, self.regex)
        self.replace_fn = replace_fn
        logger.debug("__init__(self=%s,regex=%s,replace_fn=%s): self.replace_fn → %s", self, regex, replace_fn, self.replace_fn)
        logger.debug("<<< Exiting __init__(regex=%s,replace_fn=%s)", regex, replace_fn)

def short_replace(match, file, line_number):
    """Replace a Short: ... cobra command description with an internationalization
    """
    logger.debug(">>> Entering short_replace(match=%s,file=%s,line_number=%s)", match, file, line_number)
    sys.stdout.write('{}i18n.T({}),\n'.format(match.group(1), match.group(2)))
    logger.debug("<<< Exiting short_replace(match=%s,file=%s,line_number=%s)", match, file, line_number)

SHORT_MATCH = MatchHandler(r'(\s+Short:\s+)("[^"]+"),', short_replace)

def import_replace(match, file, line_number):
    """Add an extra import for the i18n library.
    Doesn't try to be smart and detect if it's already present, assumes a
    gofmt round wil fix things.
    """
    logger.debug(">>> Entering import_replace(match=%s,file=%s,line_number=%s)", match, file, line_number)
    sys.stdout.write('{}\n"k8s.io/kubectl/pkg/util/i18n"\n'.format(match.group(1)))
    logger.debug("<<< Exiting import_replace(match=%s,file=%s,line_number=%s)", match, file, line_number)

IMPORT_MATCH = MatchHandler('(.*"k8s.io/kubectl/pkg/cmd/util")', import_replace)


def string_flag_replace(match, file, line_number):
    """Replace a cmd.Flags().String("...", "", "...") with an internationalization
    """
    logger.debug(">>> Entering string_flag_replace(match=%s,file=%s,line_number=%s)", match, file, line_number)
    sys.stdout.write('{}i18n.T("{})"))\n'.format(match.group(1), match.group(2)))
    logger.debug("<<< Exiting string_flag_replace(match=%s,file=%s,line_number=%s)", match, file, line_number)

STRING_FLAG_MATCH = MatchHandler('(\s+cmd\.Flags\(\).String\("[^"]*", "[^"]*", )"([^"]*)"\)', string_flag_replace)


def long_string_replace(match, file, line_number):
    logger.debug(">>> Entering long_string_replace(match=%s,file=%s,line_number=%s)", match, file, line_number)
    logger.debug("<<< Exiting long_string_replace(match=%s,file=%s,line_number=%s)", match, file, line_number)
    return '{}i18n.T({}){}'.format(match.group(1), match.group(2), match.group(3))

LONG_DESC_MATCH = MatchHandler('(LongDesc\()(`[^`]+`)([^\n]\n)', long_string_replace)

EXAMPLE_MATCH = MatchHandler('(Examples\()(`[^`]+`)([^\n]\n)', long_string_replace)

def replace(filename, matchers, multiline_matchers):
    """Given a file and a set of matchers, run those matchers
    across the file and replace it with the results.
    """
    logger.debug(">>> Entering replace(filename=%s,matchers=%s,multiline_matchers=%s)", filename, matchers, multiline_matchers)
    # Run all the matchers
    line_number = 0
    logger.debug("replace(filename=%s,matchers=%s,multiline_matchers=%s): line_number → %s", filename, matchers, multiline_matchers, line_number)
    import time; __log_start = time.time()
    for line in fileinput.input(filename, inplace=True):
        line_number += 1
        matched = False
        logger.debug("replace(filename=%s,matchers=%s,multiline_matchers=%s): matched → %s", filename, matchers, multiline_matchers, matched)
        for matcher in matchers:
            match = matcher.regex.match(line)
            logger.debug("replace(filename=%s,matchers=%s,multiline_matchers=%s): match → %s", filename, matchers, multiline_matchers, match)
            if match:
                matcher.replace_fn(match, filename, line_number)
                matched = True
                break
        if not matched:
            sys.stdout.write(line)
    sys.stdout.flush()
    logger.info("replace(filename,matchers,multiline_matchers)=%s,%s,%s: database operation took %s ms", filename, matchers, multiline_matchers, int((time.time() - __log_start) * 1000))
    logger.debug("replace(filename=%s,matchers=%s,multiline_matchers=%s): content → %s", filename, matchers, multiline_matchers, content)
    with open(filename, 'r') as datafile:
        logger.error("Exception in replace(filename=%s,matchers=%s,multiline_matchers=%s)", filename, matchers, multiline_matchers, exc_info=True)
        content = datafile.read()
        for matcher in multiline_matchers:
            match = matcher.regex.search(content)
            while match:
                rep = matcher.replace_fn(match, filename, 0)
                logger.debug("replace(filename=%s,matchers=%s,multiline_matchers=%s): rep → %s", filename, matchers, multiline_matchers, rep)
                # Escape back references in the replacement string
                # (And escape for Python)
                # (And escape for regex)
                rep = re.sub('\\\\(\\d)', '\\\\\\\\\\1', rep)
                content = matcher.regex.sub(rep, content, 1)
                match = matcher.regex.search(content)
        sys.stdout.write(content)

    # gofmt the file again
    from subprocess import call
    call(["goimports", "-w", filename])
    logger.debug("<<< Exiting replace(filename=%s,matchers=%s,multiline_matchers=%s)", filename, matchers, multiline_matchers)

replace(sys.argv[1], [SHORT_MATCH, IMPORT_MATCH, STRING_FLAG_MATCH], [LONG_DESC_MATCH, EXAMPLE_MATCH])
