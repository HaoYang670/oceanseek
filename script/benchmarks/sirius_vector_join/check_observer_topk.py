"""Check DBMS_VECTOR.SIRIUS_TOPK on a GPU-enabled observer using two disposable tables.

For the privilege check, pass --denied-user with OB_DENIED_PASSWORD. This existing
account must be able to open the database and execute DBMS_VECTOR, and must lack
SELECT on the disposable tables. The script does not change grants.
"""

import argparse
import json
import math
import os
import uuid

import pymysql


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=2881)
    parser.add_argument('--user', required=True)
    parser.add_argument('--database', required=True)
    parser.add_argument('--denied-user')
    args = parser.parse_args()
    tag = uuid.uuid4().hex[:12]
    probes, corpus = f'sirius_q_{tag}', f'sirius_c_{tag}'
    con = pymysql.connect(host=args.host, port=args.port, user=args.user, database=args.database,
                          password=os.environ.get('OB_PASSWORD', ''), autocommit=True)
    with con, con.cursor() as cur:
        tables = []

        def search(nq=2, k=2, source=corpus, cursor=cur, pack_rows=4096):
            params = (probes, 'qid', 'qvec', source, 'did', 'dvec', nq, k)
            if pack_rows is not None:
                params += (pack_rows,)
            cursor.execute('SELECT DBMS_VECTOR.SIRIUS_TOPK(' + ','.join(['%s'] * len(params)) + ')', params)
            return json.loads(cursor.fetchone()[0])

        def require_error(call):
            try:
                call()
            except pymysql.MySQLError:
                return
            raise AssertionError('expected SQL error')

        try:
            for name, key, vec in ((probes, 'qid', 'qvec'), (corpus, 'did', 'dvec')):
                cur.execute(f'CREATE TABLE {name} ({key} BIGINT PRIMARY KEY, {vec} VECTOR(3))')
                tables.append(name)
            assert search() == search(pack_rows=None) == []
            cur.execute(f"INSERT INTO {probes} VALUES (9,'[0,1,0]'),(-8,'[1,0,0]')")
            assert search() == []
            cur.execute(f"INSERT INTO {corpus} VALUES (7,'[1,0,0]')")
            assert [(qid, did) for qid, did, _ in search(k=10)] == [(-8, 7), (9, 7)]
            borrowed = search(k=10, pack_rows=None)
            assert borrowed == search(k=10)
            cur.execute(f'DELETE FROM {corpus} WHERE did=7')
            # 4098 rows span a complete 4096-row tile and a short final tile.
            cur.executemany(f'INSERT INTO {corpus} VALUES (%s,%s)',
                            [(i, '[-1,-1,1]') for i in range(4094)] +
                            [(4094, '[1,0,0]'), (4095, '[0,1,0]'),
                             (2**62, '[1,0.1,0]'), (2**62 + 1, '[0.1,1,0]')])
            actual = search()
            expected = []
            for qid in (-8, 9):
                cur.execute(f'SELECT c.did, COSINE_DISTANCE(c.dvec, p.qvec) AS d '
                            f'FROM {corpus} c CROSS JOIN {probes} p WHERE p.qid=%s '
                            'ORDER BY d,c.did LIMIT 2', (qid,))
                expected.extend((qid, did, dist) for did, dist in cur.fetchall())
            for matches in (actual, search(pack_rows=0)):
                assert len(matches) == len(expected)
                for (qid, did, dist), (expq, expd, expdist) in zip(matches, expected):
                    assert (qid, did) == (expq, expd)
                    assert math.isclose(dist, expdist, abs_tol=2e-5)
            assert search(nq=1) == actual[:2]
            require_error(lambda: search(nq=0))
            require_error(lambda: search(nq=128, k=64))
            require_error(lambda: search(pack_rows=-1))
            require_error(lambda: search(source=corpus + '`invalid'))
            for bad in (None, '[0,0,0]'):
                cur.execute(f'INSERT INTO {corpus} VALUES (-1,%s)', (bad,))
                require_error(search)
                require_error(lambda: search(pack_rows=0))
                cur.execute(f'DELETE FROM {corpus} WHERE did=-1')
            # Fail at the far end of the scan after earlier executor batches were
            # borrowed. A subsequent query must be able to acquire pages again.
            late = 2**63 - 1
            cur.execute(f'INSERT INTO {corpus} VALUES (%s,%s)', (late, '[0,0,0]'))
            require_error(lambda: search(pack_rows=0))
            cur.execute(f'DELETE FROM {corpus} WHERE did=%s', (late,))
            assert [(q, i) for q, i, _ in search(pack_rows=0)] == [(q, i) for q, i, _ in actual]
            con.begin()
            try:
                cur.execute(f"INSERT INTO {corpus} VALUES (-1,'[0,0,1]')")
                require_error(search)
            finally:
                con.rollback()
            if args.denied_user:
                denied = pymysql.connect(host=args.host, port=args.port, user=args.denied_user,
                                         database=args.database, autocommit=True,
                                         password=os.environ.get('OB_DENIED_PASSWORD', ''))
                with denied, denied.cursor() as other:
                    for operation in (lambda: other.execute(f'SELECT did FROM {corpus} LIMIT 1'),
                                      lambda: search(cursor=other)):
                        try:
                            operation()
                        except pymysql.MySQLError as exc:
                            if exc.args[0] != 1142:
                                raise
                        else:
                            raise AssertionError('expected table SELECT access denial')
            print('Passed native top-k, SQL parity across tiles, transaction and input checks.')
        finally:
            for name in reversed(tables):
                cur.execute(f'DROP TABLE {name}')


if __name__ == '__main__':
    main()
