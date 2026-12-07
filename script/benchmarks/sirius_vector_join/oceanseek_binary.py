"""Bounded native VECTOR reads using mysql-connector-python==26.10.0 and NumPy."""

from struct import unpack_from
from time import perf_counter

import mysql.connector
from mysql.connector.constants import FieldFlag, FieldType
from mysql.connector.protocol import MySQLProtocol
import numpy as np


def identifier(name):
    if not name or '\0' in name:
        raise ValueError('Expected a single SQL identifier')
    return '`' + name.replace('`', '``') + '`'


class _VectorProtocol(MySQLProtocol):
    """Specialize the pinned pure-Python connector's binary row decoder for one SELECT."""

    def __init__(self, dims):
        # The binary result row's null map reserves its first two bits.
        self.null_bytes = (dims + 1 + 2 + 7) // 8
        self.data_offset = self.null_bytes + 8
        self.row_bytes = self.data_offset + dims * 4

    def _parse_binary_values(self, fields, packet, charset='utf-8'):
        if any(packet[:self.null_bytes]):
            raise ValueError('NULL id, vector or coordinate in native scan')
        if len(packet) != self.row_bytes:
            raise ValueError('Unexpected native binary result row length')
        row_id, = unpack_from('<q', packet, self.null_bytes)
        return row_id, memoryview(packet)[self.data_offset:]


class BinarySession:
    """Use one connection and one OceanSeek read SCN for separate vector scans."""

    def __init__(self, host, port, user, password, database):
        self.connection = mysql.connector.connect(host=host, port=port, user=user, password=password,
                                                  database=database, use_pure=True, autocommit=True)
        self.pack_seconds = 0.0

    def __enter__(self):
        try:
            with self.connection.cursor() as cursor:
                cursor.execute('SET ob_query_timeout = 600000000')
        except BaseException:
            self.connection.close()
            raise
        return self

    def __exit__(self, exc_type, exc, tb):
        self.connection.close()

    def snapshot(self):
        with self.connection.cursor() as cursor:
            cursor.execute('SELECT CURRENT_SCN()')
            return int(cursor.fetchone()[0])

    def tiles(self, table, id_column, vector_column, dims, scn, tile_rows, limit=None):
        if any(type(n) is not int or n < 1 for n in (dims, scn, tile_rows)):
            raise ValueError('Expected positive integer dims, SCN and tile size')
        if limit is not None and (type(limit) is not int or limit < 1):
            raise ValueError('Expected a positive integer row limit')
        with self.connection.cursor() as cursor:
            cursor.execute('SELECT column_type FROM information_schema.columns '
                           'WHERE table_schema=DATABASE() AND table_name=%s AND column_name=%s',
                           (table, vector_column))
            row = cursor.fetchone()
            if not row or row[0].upper() != f'VECTOR({dims})':
                raise ValueError(f'Expected native VECTOR({dims}) in {table}.{vector_column}')

        vec = identifier(vector_column)
        row_id = identifier(id_column)
        coords = ', '.join(f'ELEMENT_AT({vec}, {index})' for index in range(1, dims + 1))
        sql = f'SELECT {row_id}, {coords} FROM {identifier(table)} AS OF SNAPSHOT {scn}'
        if limit is not None:
            sql += f' ORDER BY {row_id} LIMIT {limit}'

        cursor = self.connection.cursor(prepared=True)
        protocol = self.connection._protocol
        try:
            cursor.execute(sql)
            fields = cursor.description
            if (len(fields) != dims + 1 or fields[0][1] != FieldType.LONGLONG
                    or fields[0][7] & FieldFlag.UNSIGNED
                    or any(col[1] != FieldType.FLOAT for col in fields[1:])):
                raise ValueError('Expected signed BIGINT id and FP32 coordinates')
            self.connection._protocol = _VectorProtocol(dims)
            while self.connection.unread_result:
                rows, _ = self.connection.get_rows(count=tile_rows, binary=True, columns=fields)
                if rows:
                    start = perf_counter()
                    ids = np.empty(len(rows), dtype=np.int64)
                    values = np.empty((len(rows), dims), dtype=np.float32)
                    for index, (doc_id, payload) in enumerate(rows):
                        ids[index] = doc_id
                        values[index] = np.frombuffer(payload, dtype='<f4')
                    del rows
                    self.pack_seconds += perf_counter() - start
                    yield ids, values
        finally:
            self.connection._protocol = protocol
            if self.connection.unread_result:
                # Cancelling a scan closes its session without buffering the remaining corpus.
                self.connection.close()
            else:
                cursor.close()
