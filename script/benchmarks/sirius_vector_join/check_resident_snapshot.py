"""Exercise explicit device snapshots on a GPU-enabled MySQL-mode OceanSeek observer.

Uses PyMySQL and mysql-connector-python and creates disposable tables in --database.
For the optional privilege test, supply an
existing limited --privilege-user with OB_PRIVILEGE_PASSWORD. Only the disposable
tables get temporary grants. --stress-lifecycle retires more than 1 GiB worth of
snapshots via each of connection reset and disconnect.
"""

import argparse
from contextlib import ExitStack
import json
import math
import os
import struct
import uuid

import mysql.connector
import pymysql


def scalar(cur, statement, params=()):
    cur.execute(statement, params)
    return cur.fetchone()[0]


def pin(cur, table, scn):
    return int(scalar(cur, "SELECT DBMS_VECTOR.SIRIUS_PIN(%s,'id','v',%s)", (table, scn)))


def unpin(cur, handle):
    assert scalar(cur, "SELECT DBMS_VECTOR.SIRIUS_UNPIN(%s)", (handle,)) == 1


def search(cur, q, c, offset=0, count=2, k=1, newer=None):
    args = (q, c, offset, count, k) + (() if newer is None else (newer,))
    return json.loads(scalar(cur, "SELECT DBMS_VECTOR.SIRIUS_SEARCH("
                             + ",".join("%s" for _ in args) + ")", args))


def wire(rows, dims=2):
    return (struct.pack("<4sII", b"SVQ1", dims, len(rows))
            + b"".join(struct.pack(f"<q{dims}f", qid, *v) for qid, v in rows))


def batch(cur, c, payload, k=1):
    return json.loads(scalar(cur, "SELECT DBMS_VECTOR.SIRIUS_SEARCH_BATCH(%s,%s,%s)", (c, payload, k)))


def search_table(cur, corpus, table, scn, count=2, k=1, newer=None, id_col="id", vec_col="v"):
    args = (corpus, table, id_col, vec_col, scn, count, k) + (() if newer is None else (newer,))
    return json.loads(scalar(cur, "SELECT DBMS_VECTOR.SIRIUS_SEARCH_TABLE("
                             + ",".join("%s" for _ in args) + ")", args))


def denied(operation, error_code=None):
    try:
        operation()
    except (pymysql.MySQLError, mysql.connector.Error) as exc:
        if error_code is not None and exc.args[0] != error_code:
            raise
    else:
        raise AssertionError("SQL operation unexpectedly succeeded")


def check_hits(rows, ids):
    assert [tuple(row[:2]) for row in rows] == ids, rows
    assert all(math.isclose(row[2], 0, abs_tol=2e-5) for row in rows), rows


def reset_connection(conn, database):
    # PyMySQL exposes COM_RESET_CONNECTION via its command API.
    conn._execute_command(0x1F, b"")
    conn._read_ok_packet()
    conn.select_db(database)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=2881)
    parser.add_argument("--user", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--privilege-user")
    parser.add_argument("--stress-lifecycle", action="store_true")
    args = parser.parse_args()

    def connect(user=None):
        password_var = "OB_PRIVILEGE_PASSWORD" if user else "OB_PASSWORD"
        return pymysql.connect(host=args.host, port=args.port, database=args.database,
                               user=user or args.user, password=os.environ.get(password_var, ""),
                               autocommit=True, binary_prefix=True)

    tag = uuid.uuid4().hex[:12]
    probes, corpus, empty, resource = [f"srs_{kind}_{tag}" for kind in ("q", "c", "empty", "life")]
    with ExitStack() as stack:
        owner = stack.enter_context(connect())
        cur = stack.enter_context(owner.cursor())
        other = stack.enter_context(connect())
        update = stack.enter_context(other.cursor())
        for table, dims in ((probes, 2), (corpus, 2), (empty, 2)):
            cur.execute(f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, v VECTOR({dims}))")
            stack.callback(cur.execute, f"DROP TABLE {table}")
        cur.execute(f"INSERT INTO {probes} VALUES (20,'[0,1]'),(-10,'[1,0]')")
        cur.execute(f"INSERT INTO {corpus} VALUES (7,'[0,1]'),(-4,'[1,0]')")
        old = int(scalar(cur, "SELECT CURRENT_SCN()"))
        q, c, e = (pin(cur, table, old) for table in (probes, corpus, empty))
        expected = [(-10, -4), (20, 7)]
        check_hits(search(cur, q, c), expected)
        check_hits(search(cur, q, c, offset=1, count=4), expected[1:])
        assert search(cur, q, c, offset=2) == search(cur, q, e) == []
        check_hits(search_table(cur, c, probes, old), expected)
        check_hits(search_table(cur, c, probes, old, count=1), expected[:1])
        check_hits(search_table(cur, c, probes, old, count=128), expected)
        assert search_table(cur, c, empty, old) == search_table(cur, e, probes, old) == []
        denied(lambda: search_table(update, c, probes, old))
        for count, k, newer in [(0, 1, 0), (129, 1, 0), (1, 0, 0), (1, 65, 0), (128, 8, 0), (1, 1, 2)]:
            denied(lambda: search_table(cur, c, probes, old, count, k, newer))
        denied(lambda: search_table(cur, c, probes, old, id_col="v"))
        denied(lambda: search_table(cur, c, probes, old, vec_col="missing"))
        denied(lambda: search_table(cur, c, probes, 2**63 - 1, newer=1))
        assert pin(cur, corpus, old) == c
        unpin(cur, c)
        check_hits(search(cur, q, c), expected)
        denied(lambda: search(update, q, c))
        foreign = pin(update, probes, old)
        denied(lambda: search(update, foreign, c))
        denied(lambda: unpin(update, q))
        unpin(update, foreign)

        fresh = wire([(2**63 - 1, (0, 1)), (-2**63, (1, 0))])
        check_hits(batch(cur, c, fresh), [(2**63 - 1, 7), (-2**63, -4)])
        assert batch(cur, e, fresh) == []
        # Exercise the largest fresh request and the result-pair budget separately.
        ids = [value for i in range(512) for value in (2**63 - 1 - i, -2**63 + i)]
        many = [(qid, (1, 0) if qid < 0 else (0, 1)) for qid in ids]
        check_hits(batch(cur, c, wire(many)), [(qid, -4 if qid < 0 else 7) for qid in ids])
        pairs = batch(cur, c, wire(many[:512]), k=2)
        expected_pairs = [(qid, doc, dist) for qid in ids[:512]
                          for doc, dist in ([(-4, 0), (7, 1)] if qid < 0 else [(7, 0), (-4, 1)])]
        assert [tuple(row) for row in pairs] == expected_pairs
        denied(lambda: batch(cur, c, wire(many + [(0, (1, 0))])), 1210)
        denied(lambda: batch(cur, c, wire(many[:513]), k=2), 1210)
        blobs = f"srs_blobs_{tag}"
        cur.execute(f"CREATE TABLE {blobs} (id INT PRIMARY KEY, request LONGBLOB) LOB_INROW_THRESHOLD=0")
        stack.callback(cur.execute, f"DROP TABLE {blobs}")
        stored = wire([(i, (1, 0)) for i in range(128)])
        cur.execute(f"INSERT INTO {blobs} VALUES (1,%s)", (stored,))
        stored_hits = scalar(cur, f"SELECT DBMS_VECTOR.SIRIUS_SEARCH_BATCH(%s,request,1) FROM {blobs}", (c,))
        check_hits(json.loads(stored_hits), [(i, -4) for i in range(128)])
        for malformed in (b"", fresh[:-1], fresh + b"x", b"SVQ2" + fresh[4:],
                          wire([(1, (1,))], 1), wire([]), wire([(1, (0, 0))]),
                          wire([(3, (1, 0)), (3, (0, 1))]), wire([(1, (float("nan"), 1))]),
                          wire([(1, (1, float("inf")))]), b"x" * (1024 * 1024 + 1)):
            denied(lambda: batch(cur, e, malformed))
        check_hits(search(cur, q, c), expected)

        update.execute(f"DELETE FROM {corpus} WHERE id=-4")
        update.execute(f"INSERT INTO {corpus} VALUES (5,'[1,0]')")
        update.execute(f"INSERT INTO {probes} VALUES (30,'[1,0]')")
        new = int(scalar(cur, "SELECT CURRENT_SCN()"))
        q_new = pin(cur, probes, new)
        check_hits(search(cur, q, c), expected)
        denied(lambda: search(cur, q_new, c))
        check_hits(search_table(cur, c, probes, old, count=3), expected)
        denied(lambda: search_table(cur, c, probes, new))
        check_hits(search_table(cur, c, probes, new, count=3, newer=1), expected + [(30, -4)])
        denied(lambda: pin(cur, corpus, new))  # Four distinct snapshots already in use.
        check_hits(search(cur, q_new, c, offset=2, newer=1), [(30, -4)])
        unpin(cur, e)
        c_new = pin(cur, corpus, new)
        denied(lambda: search(cur, q, c_new, newer=1))
        check_hits(search(cur, q_new, c_new), [(-10, 5), (20, 7)])
        denied(lambda: search_table(cur, c_new, probes, old, newer=1))
        check_hits(search_table(cur, c_new, probes, new), [(-10, 5), (20, 7)])
        wrong = f"srs_dim_{tag}"
        cur.execute(f"CREATE TABLE {wrong} (id BIGINT PRIMARY KEY, v VECTOR(3))")
        stack.callback(cur.execute, f"DROP TABLE {wrong}")
        denied(lambda: search_table(cur, c_new, wrong, int(scalar(cur, "SELECT CURRENT_SCN()")), newer=1))
        owner.begin()
        try:
            cur.execute(f"UPDATE {corpus} SET v='[-1,0]' WHERE id=5")
            denied(lambda: search(cur, q, c))
            denied(lambda: batch(cur, c, fresh))
            denied(lambda: search_table(cur, c, probes, old))
        finally:
            owner.rollback()
        for handle in (q_new, c_new):
            unpin(cur, handle)
            denied(lambda: unpin(cur, handle))
        update.execute(f"INSERT INTO {corpus} VALUES (99,'[0,0]')")
        bad_scn = int(scalar(cur, "SELECT CURRENT_SCN()"))
        denied(lambda: pin(cur, corpus, bad_scn))
        denied(lambda: search_table(cur, c, corpus, bad_scn, count=10, newer=1))
        update.execute(f"INSERT INTO {empty} VALUES (1,NULL)")
        null_scn = int(scalar(cur, "SELECT CURRENT_SCN()"))
        denied(lambda: search_table(cur, c, empty, null_scn, newer=1))
        check_hits(search_table(cur, c, probes, old), expected)  # Failed scan released the SPI cursor.
        update.execute(f"DELETE FROM {corpus} WHERE id=99")
        denied(lambda: pin(cur, corpus, 2**63 - 1))
        check_hits(batch(cur, c, fresh), [(2**63 - 1, 7), (-2**63, -4)])
        print("Passed signed IDs, ordering, immutable snapshots, fresh probes, input and transaction checks.", flush=True)

        if args.privilege_user:
            db = "`" + args.database.replace("`", "``") + "`"
            grantee = args.privilege_user.split("@", 1)[0]
            grants = set()

            def grant(table):
                cur.execute(f"GRANT SELECT ON {db}.{table} TO %s@%s", (grantee, "%"))
                grants.add(table)

            def revoke(table):
                cur.execute(f"REVOKE SELECT ON {db}.{table} FROM %s@%s", (grantee, "%"))
                grants.remove(table)

            def clear_grants():
                for table in list(grants):
                    revoke(table)

            stack.callback(clear_grants)
            for table in (probes, corpus):
                grant(table)
            with connect(args.privilege_user) as limited, limited.cursor() as low:
                lq, lc = pin(low, probes, new), pin(low, corpus, new)
                check_hits(search(low, lq, lc), [(-10, 5), (20, 7)])
                check_hits(search_table(low, lc, probes, new), [(-10, 5), (20, 7)])
                revoke(corpus)
                denied(lambda: search(low, lq, lc), 1142)
                denied(lambda: search_table(low, lc, probes, new), 1142)
                denied(lambda: batch(low, lc, fresh), 1142)
                grant(corpus)
                revoke(probes)
                denied(lambda: search(low, lq, lc), 1142)
                denied(lambda: search_table(low, lc, probes, new), 1142)
                revoke(corpus)
            print("Passed revocation checks for both input tables and the client-probe API.", flush=True)
        policy = f"srs_policy_{tag}"
        update.execute(f"CREATE POLICY {policy} ON {corpus} FOR SELECT USING (id < 0)")
        update.execute(f"ALTER TABLE {corpus} ENABLE ROW LEVEL SECURITY")
        denied(lambda: search(cur, q, c))
        denied(lambda: batch(cur, c, fresh))
        denied(lambda: pin(cur, corpus, int(scalar(cur, "SELECT CURRENT_SCN()"))))
        denied(lambda: search_table(cur, c, probes, old))  # Pinned corpus now has a policy.
        policy_scn = int(scalar(cur, "SELECT CURRENT_SCN()"))
        denied(lambda: search_table(cur, q, corpus, policy_scn, newer=1))  # Native probe source has a policy.

        update.execute(f"ALTER TABLE {corpus} DISABLE ROW LEVEL SECURITY")
        update.execute(f"DROP POLICY {policy} ON {corpus}")
        update.execute(f"ALTER TABLE {corpus} ADD COLUMN extra INT")
        denied(lambda: search(cur, q, c))
        denied(lambda: batch(cur, c, fresh))
        unpin(cur, c)
        altered = pin(cur, corpus, int(scalar(cur, "SELECT CURRENT_SCN()")))
        update.execute(f"DROP TABLE {corpus}")
        update.execute(f"CREATE TABLE {corpus} (id BIGINT PRIMARY KEY,v VECTOR(2),extra INT)")
        denied(lambda: batch(cur, altered, fresh))
        denied(lambda: search_table(cur, altered, probes, new))
        unpin(cur, altered)
        unpin(cur, q)
        lifecycle_table = probes
        if args.stress_lifecycle:
            cur.execute(f"CREATE TABLE {resource} (id BIGINT PRIMARY KEY, v VECTOR(256))")
            stack.callback(cur.execute, f"DROP TABLE {resource}")
            cur.execute(f"INSERT INTO {resource} VALUES (0,%s)", (json.dumps([1] * 256),))
            for shift in range(14):
                cur.execute(f"INSERT INTO {resource} SELECT id+%s,v FROM {resource}", (1 << shift,))
            lifecycle_table = resource
        final_scn = int(scalar(cur, "SELECT CURRENT_SCN()"))
        password = os.environ.get("OB_PASSWORD", "")
        with mysql.connector.connect(host=args.host, port=args.port, user=args.user, password=password,
                                     database=args.database, use_pure=True, autocommit=True) as same:
            with same.cursor() as before:
                old_handle = pin(before, probes, final_scn)
                connection_id = scalar(before, "SELECT CONNECTION_ID()")
            same.cmd_change_user(args.user, password, args.database)
            same.autocommit = True
            with same.cursor() as after:
                assert scalar(after, "SELECT CONNECTION_ID()") == connection_id
                denied(lambda: unpin(after, old_handle))
                unpin(after, pin(after, probes, final_scn))
        print("Passed same-user COM_CHANGE_USER on the same connection ID.", flush=True)
        repeats = 65 if args.stress_lifecycle else 2
        for _ in range(repeats):
            h = pin(update, lifecycle_table, final_scn)
            reset_connection(other, args.database)
            denied(lambda: unpin(update, h))
        for _ in range(repeats):
            with connect() as once, once.cursor() as single:
                pin(single, lifecycle_table, final_scn)
        h = pin(cur, lifecycle_table, final_scn)
        unpin(cur, h)
        print(f"Passed schema invalidation and {repeats} pin/reset and pin/disconnect cycles.", flush=True)


if __name__ == "__main__":
    main()
