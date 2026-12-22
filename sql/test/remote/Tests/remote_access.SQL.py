import os
import sys
import tempfile
import threading

from MonetDBtesting import tpymonetdb as pymonetdb
from MonetDBtesting import process
from MonetDBtesting.sqltest import SQLTestCase

# common objects in both nodes
SCHEMA = "team"
ROLE = "member"
TABLE = "foo"
REMOTE = 'node_b.foo'

setup = f"""
CREATE ROLE {ROLE};
CREATE SCHEMA {SCHEMA} AUTHORIZATION {ROLE};

CREATE USER alice WITH PASSWORD 'alice123' NAME 'alice';
GRANT {ROLE} TO alice;

CREATE USER bob WITH PASSWORD 'bob123' NAME 'bob';
"""

ddl_a = f"""
SET SCHEMA {SCHEMA};
CREATE TABLE {TABLE} (n INT);
INSERT INTO {TABLE} VALUES (1), (2), (3);
CREATE REMOTE TABLE \"{REMOTE}\" (n INT)
"""
ddl_a += "ON '{}';"

ddl_b = f"""
SET SCHEMA {SCHEMA};
CREATE TABLE {TABLE} (n INT);
INSERT INTO {TABLE} VALUES (41), (42);
"""

with tempfile.TemporaryDirectory() as TMPDIR:
    name_a = "node_a"
    path_a = os.path.join(TMPDIR, name_a)
    os.mkdir(path_a)

    name_b = "node_b"
    path_b = os.path.join(TMPDIR, name_b)
    os.mkdir(path_b)

    with (
        process.server(
            mapiport="0",
            dbname=name_a,
            dbfarm=path_a,
            stdin=process.PIPE,
            stdout=process.PIPE,
            stderr=process.PIPE,
        ) as msrv_a,
        process.server(
            mapiport="0",
            dbname=name_b,
            dbfarm=path_b,
            stdin=process.PIPE,
            stdout=process.PIPE,
            stderr=process.PIPE,
        ) as msrv_b,
        SQLTestCase(server=msrv_a) as root_a,
        SQLTestCase(server=msrv_b) as root_b,
        SQLTestCase(username="alice", password="alice123", server=msrv_a) as alice,
        SQLTestCase(username="bob", password="bob123", server=msrv_a) as bob,
    ):
        remote_uri = f"mapi:monetdb://localhost:{msrv_b.dbport}/node_b/{SCHEMA}/{TABLE}"

        # setup in node a
        root_a.connect()
        root_a.execute(setup)
        root_a.execute(ddl_a.format(remote_uri))

        # setup in node b
        root_b.connect()
        root_b.execute(setup)
        root_b.execute(ddl_b)

        alice.connect()

        # alice with default role (alice)

        alice.execute(f"SELECT current_user, current_role").assertDataResultMatch(
            [('alice', 'alice')]
        )

        alice.execute(f"SELECT * FROM {SCHEMA}.{TABLE}").assertFailed(
            err_code="42000",
            err_message=f"SELECT: access denied for alice to table '{SCHEMA}.{TABLE}'",
        )

        alice.execute(f"SELECT * FROM {SCHEMA}.\"{REMOTE}\"").assertFailed(
            err_code="42000",
            err_message=f"SELECT: access denied for alice to table '{SCHEMA}.{REMOTE}'",
        )

        # alice with authorized role (member)

        alice.execute(f"SET ROLE {ROLE}").assertSucceeded()

        alice.execute(f"SELECT current_user, current_role").assertDataResultMatch(
            [('alice', f'{ROLE}')]
        )

        alice.execute(f"SELECT * FROM {SCHEMA}.{TABLE}").assertDataResultMatch(
            [(1,), (2,), (3,)]
        )

        alice.execute(f"SELECT * FROM {SCHEMA}.\"{REMOTE}\"").assertDataResultMatch(
            [(41,), (42,)]
        )

        bob.connect()

        # bob with default role (bob)

        bob.execute(f"SELECT current_user, current_role").assertDataResultMatch(
            [('bob', 'bob')]
        )

        bob.execute(f"SET ROLE {ROLE}").assertFailed(
            err_code="HY009",
            err_message=f"Role ({ROLE}) missing",
        )

        bob.execute(f"SELECT * FROM {SCHEMA}.{TABLE}").assertFailed(
            err_code="42000",
            err_message=f"SELECT: access denied for bob to table '{SCHEMA}.{TABLE}'",
        )

        bob.execute(f"SELECT * FROM {SCHEMA}.\"{REMOTE}\"").assertFailed(
            err_code="42000",
            err_message=f"SELECT: access denied for bob to table '{SCHEMA}.{REMOTE}'",
        )
