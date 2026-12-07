# SPDX-License-Identifier: MPL-2.0
#
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0.  If a copy of the MPL was not distributed with this
# file, You can obtain one at https://mozilla.org/MPL/2.0/.
#
# For copyright information, see the file debian/copyright.

import re

def filter(tab):
    res = []
    for row in tab:
        if row[0].find('usec') < 0:
            res.append(row)
    return res

def function_histogram(tab):
    histo = {}
    for row in tab:
        if row[0].find('usec') < 0:
            g = re.match(r'^[^#].*\s([a-zA-Z_][a-zA-Z_0-9]*\.[a-zA-Z_][a-zA-Z_0-9]*)\(.*;', row[0])
            if g:
                f = g.group(1)
                if f in histo:
                    histo[f]+=1
                else:
                    histo[f]=1
    nhisto = []
    for key,val in histo.items():
        nhisto.append((key, str(val)))
    return sorted(nhisto)

# Returns functions returning more than one parameter in the MAL plan, at the moment, all returning parameters must be bats
def function_with_more_than_one_result_bat(tab):
    histo = {}
    for row in tab:
        if row[0].find('usec') < 0:
            g = re.match(r'^[^#].*\(([A-Z]\_[0-9]+:bat\[:[a-z]+\],?\ ?)+\)\ :=\ .*;', row[0])
            if g:
                g2 = re.match(r'^[^#].*\s([a-zA-Z_][a-zA-Z_0-9]*\.[a-zA-Z_][a-zA-Z_0-9]*)\(.*;', row[0])
                if g2:
                    f = g2.group(1)
                    if f in histo:
                        histo[f]+=1
                    else:
                        histo[f]=1
    nhisto = []
    for key,val in histo.items():
        nhisto.append((key, str(val)))
    return sorted(nhisto)

# Parse optimizer run statistics from EXPLAIN SHOW DETAILS output
# Returns a list of dicts with keys: index, name, changes, time_usec
def optimizer_run_stats(tab):
    runs = []
    pat = re.compile(r'^.*?#\s+(\d+)\s+(\S+)\s+(\d+)\s+actions\s+(\d+)\s+usec')
    for row in tab:
        m = pat.match(row[0])
        if m:
            runs.append({
                'index': int(m.group(1)),
                'name': m.group(2),
                'changes': int(m.group(3)),
                'time_usec': int(m.group(4))
            })
    return runs

# Filter EXPLAIN SHOW DETAILS output to show optimizer names and action counts.
# Returns a sorted list of (optimizer_name, count_str) tuples for all optimizers that ran.
# Suitable for use in sqllogic test files:
#
#   query T python .explain.optimizer_actions
#   EXPLAIN SHOW DETAILS SELECT ... ;
#   ----
#   simplify_math 6
#   dce 3
#
def optimizer_actions(tab):
    runs = optimizer_run_stats(tab)
    return [[f"{r['name']} {r['changes']}"] for r in sorted(runs, key=lambda x: x['index']) if r['changes'] > 0]


def _line_indent(s):
    i = 0
    while i + 1 < len(s) and s[i] == '|' and s[i + 1] == ' ':
        i += 2
    return i, s[i:]


def _format_prop_value(prop, value):
    if prop.upper() in ('NUNIQUES', 'COUNT', 'SELECTIVITY'):
        try:
            f = float(value)
            return str(int(round(f)))
        except ValueError:
            return value
    return value


def _extract_prop_from_lines(lines, prop):
    pat = re.compile(r'\b' + re.escape(prop) + r'\s+("([^"\\]|\\.)*"|[-+]?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?)', re.IGNORECASE)
    out = []
    for line in lines:
        for m in pat.finditer(line):
            out.append(_format_prop_value(prop, m.group(1)))
    return out


def _operator_result_lines(tab, operator, occ=None):
    """Return list of text-line lists containing properties for operator occurrences."""
    op = ' '.join(operator.strip().lower().split())
    op_norm = op.replace(' ', '')
    stack = []
    open_list = []
    for row in tab:
        line = row[0]
        indent, rest = _line_indent(line)
        rest_stripped = rest.strip()
        m = re.match(r'^([a-zA-Z_][a-zA-Z_ ]*?)\s*\(', rest_stripped)
        if m:
            name = ' '.join(m.group(1).strip().lower().split())
            is_target = (name.replace(' ', '') == op_norm)
            stack.append((indent, name, is_target, len(open_list) if is_target else None))
            if is_target:
                open_list.append({'indent': indent, 'lines': [line]})
            continue
        if rest_stripped.startswith(')'):
            matched = None
            while stack:
                top = stack.pop()
                if top[0] == indent:
                    matched = top
                    break
            if matched is not None and matched[2]:
                idx = matched[3]
                if idx is not None and idx < len(open_list):
                    open_list[idx]['lines'].append(line)
    out = []
    for i, item in enumerate(open_list):
        if occ is None or i == occ:
            out.append(item['lines'])
    return out


def rel_prop(tab, operator, prop, occ=0, which=0):
    """Extract a property from a relational operator explain output lines.

    operator: relational operator name, e.g. group by, project, table
    prop: property name, e.g. NUNIQUES, MIN, MAX, SELECTIVITY, COUNT
    occ: which operator occurrence (0-based), or None for all
    which: which property match within the selected occurrence (0-based), or None for all

    Numeric properties (NUNIQUES/COUNT/SELECTIVITY) are rounded to integer for stability.
    Returns list of single-column rows.
    """
    blocks = _operator_result_lines(tab, operator, occ=occ)
    vals = []
    for lines in blocks:
        found = _extract_prop_from_lines(lines, prop)
        if which is None:
            vals.extend(found)
        elif 0 <= which < len(found):
            vals.append(found[which])
    return [[v] for v in vals]


def _make_prop_filter(name):
    # names like: group_by_nuniques, group_by_nuniques_0, project_nuniques_1, table_nuniques
    # or: nuniques_group_by_0
    # optional trailing _<occ> selects operator occurrence; default 0.
    m = re.match(r'^(?P<op>.+)_(?P<prop>nuniques|selectivity|count|min|max)(?:_(?P<occ>\d+))?$', name, re.IGNORECASE)
    if not m:
        m = re.match(r'^(?P<prop>nuniques|selectivity|count|min|max)_(?P<op>.+?)(?:_(?P<occ>\d+))?$', name, re.IGNORECASE)
    if not m:
        raise AttributeError(name)
    prop = m.group('prop').upper()
    op = m.group('op').replace('_', ' ').strip().lower()
    occ = int(m.group('occ')) if m.group('occ') is not None else 0
    def f(tab):
        return rel_prop(tab, op, prop, occ=occ, which=0)
    f.__name__ = name
    return f

# filter for explain show all details queries
# query T python .explain.group_by_nuniques_1
# returns nuniques for second result column
def __getattr__(name):
    return _make_prop_filter(name)
