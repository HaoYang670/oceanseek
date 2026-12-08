CREATE OR REPLACE PACKAGE BODY dbms_vector

  PROCEDURE do_refresh_index(
    IN     idx_name               VARCHAR(65535),
    IN     table_name             VARCHAR(65535),
    IN     idx_vector_col         VARCHAR(65535) DEFAULT NULL,
    IN     refresh_threshold      INT DEFAULT 10000,
    IN     refresh_type           VARCHAR(65535) DEFAULT NULL
  );
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_REFRESH_INDEX);

  PROCEDURE refresh_index(
    IN     idx_name               VARCHAR(65535),
    IN     table_name             VARCHAR(65535),
    IN     idx_vector_col         VARCHAR(65535) DEFAULT NULL,
    IN     refresh_threshold      INT DEFAULT 10000,
    IN     refresh_type           VARCHAR(65535) DEFAULT NULL)
  BEGIN
    COMMIT;
    CALL do_refresh_index(idx_name, table_name, idx_vector_col, refresh_threshold, refresh_type);
  END;

  PROCEDURE do_rebuild_index (
    IN     idx_name                VARCHAR(65535),
    IN     table_name              VARCHAR(65535),
    IN     idx_vector_col          VARCHAR(65535) DEFAULT NULL,
    IN     delta_rate_threshold    FLOAT DEFAULT 0.2,
    IN     idx_organization        VARCHAR(65535) DEFAULT NULL,
    IN     idx_distance_metrics    VARCHAR(65535) DEFAULT 'EUCLIDEAN',
    IN     idx_parameters          LONGTEXT DEFAULT NULL,
    IN     idx_parallel_creation   INT DEFAULT 1
  );
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_REBUILD_INDEX);

  PROCEDURE rebuild_index(
    IN     idx_name                VARCHAR(65535),
    IN     table_name              VARCHAR(65535),
    IN     idx_vector_col          VARCHAR(65535) DEFAULT NULL,
    IN     delta_rate_threshold    FLOAT DEFAULT 0.2,
    IN     idx_organization        VARCHAR(65535) DEFAULT NULL,
    IN     idx_distance_metrics    VARCHAR(65535) DEFAULT 'EUCLIDEAN',
    IN     idx_parameters          LONGTEXT DEFAULT NULL,
    IN     idx_parallel_creation   INT DEFAULT 1)
  BEGIN
    COMMIT;
    CALL do_rebuild_index(idx_name, table_name, idx_vector_col, delta_rate_threshold, idx_organization, idx_distance_metrics, idx_parameters, idx_parallel_creation);
  END;

  PROCEDURE do_flush_index(
    IN     table_name             VARCHAR(65535),
    IN     idx_name               VARCHAR(65535)
  );
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_FLUSH_INDEX);

  PROCEDURE flush_index(
    IN     table_name             VARCHAR(65535),
    IN     idx_name               VARCHAR(65535))
  BEGIN
    COMMIT;
    CALL do_flush_index(table_name, idx_name);
  END;

  PROCEDURE do_compact_index(
    IN     table_name             VARCHAR(65535),
    IN     idx_name               VARCHAR(65535)
  );
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_COMPACT_INDEX);

  PROCEDURE compact_index(
    IN     table_name             VARCHAR(65535),
    IN     idx_name               VARCHAR(65535))
  BEGIN
    COMMIT;
    CALL do_compact_index(table_name, idx_name);
  END;

  PROCEDURE do_alter_index_params(
    IN     idx_name               VARCHAR(65535),
    IN     table_name             VARCHAR(65535),
    IN     idx_parameters         LONGTEXT,
    IN     idx_parallel_build     INT DEFAULT 0
  );
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_ALTER_INDEX_PARAMS);

  PROCEDURE alter_index_params(
    IN     idx_name               VARCHAR(65535),
    IN     table_name             VARCHAR(65535),
    IN     idx_parameters         LONGTEXT,
    IN     idx_parallel_build     INT DEFAULT 0)
  BEGIN
    COMMIT;
    CALL do_alter_index_params(idx_name, table_name, idx_parameters, idx_parallel_build);
  END;

  PROCEDURE do_refresh_index_inner(
    IN     idx_table_id           BIGINT,
    IN     refresh_threshold      INT DEFAULT 10000,
    IN     refresh_type           VARCHAR(65535) DEFAULT NULL
  );
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_REFRESH_INDEX_INNER);

  PROCEDURE refresh_index_inner(
    IN     idx_table_id           BIGINT,
    IN     refresh_threshold      INT DEFAULT 10000,
    IN     refresh_type           VARCHAR(65535) DEFAULT NULL)
  BEGIN
    COMMIT;
    CALL do_refresh_index_inner(idx_table_id, refresh_threshold, refresh_type);
  END;

  PROCEDURE do_rebuild_index_inner (
    IN     idx_table_id            BIGINT,
    IN     delta_rate_threshold    FLOAT DEFAULT 0.2,
    IN     idx_organization        VARCHAR(65535) DEFAULT NULL,
    IN     idx_distance_metrics    VARCHAR(65535) DEFAULT 'EUCLIDEAN',
    IN     idx_parameters          LONGTEXT DEFAULT NULL,
    IN     idx_parallel_creation   INT DEFAULT 1
  );
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_REBUILD_INDEX_INNER);

  PROCEDURE rebuild_index_inner(
    IN     idx_table_id            BIGINT,
    IN     delta_rate_threshold    FLOAT DEFAULT 0.2,
    IN     idx_organization        VARCHAR(65535) DEFAULT NULL,
    IN     idx_distance_metrics    VARCHAR(65535) DEFAULT 'EUCLIDEAN',
    IN     idx_parameters          LONGTEXT DEFAULT NULL,
    IN     idx_parallel_creation   INT DEFAULT 1)
  BEGIN
    COMMIT;
    CALL do_rebuild_index_inner(idx_table_id, delta_rate_threshold, idx_organization, idx_distance_metrics, idx_parameters, idx_parallel_creation);
  END;

  FUNCTION index_vector_memory_advisor (
    IN     idx_type           VARCHAR(65535),
    IN     num_vectors        BIGINT UNSIGNED,
    IN     dim_count          INT UNSIGNED,
    IN     dim_type           VARCHAR(65535) DEFAULT 'FLOAT32',
    IN     idx_parameters     LONGTEXT DEFAULT NULL,
    IN     max_tablet_vectors BIGINT UNSIGNED DEFAULT 0)
  RETURN VARCHAR(65535);
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_INDEX_VECTOR_MEMORY_ADVISOR);

  FUNCTION index_vector_memory_estimate (
    IN     table_name        VARCHAR(65535),
    IN     column_name       VARCHAR(65535),
    IN     idx_type          VARCHAR(65535),
    IN     idx_parameters    LONGTEXT DEFAULT NULL)
  RETURN VARCHAR(65535);
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_INDEX_VECTOR_MEMORY_ESTIMATE);

  FUNCTION sirius_topk (
    IN probe_table VARCHAR(256), IN probe_id_column VARCHAR(256), IN probe_vector_column VARCHAR(256),
    IN corpus_table VARCHAR(256), IN corpus_id_column VARCHAR(256), IN corpus_vector_column VARCHAR(256),
    IN probe_limit INT, IN top_k INT, IN pack_tile_rows INT DEFAULT 0)
  RETURN VARCHAR(65535);
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_SIRIUS_TOPK);

  FUNCTION sirius_pin (
    IN table_name VARCHAR(256), IN id_column VARCHAR(256), IN vector_column VARCHAR(256), IN snapshot_scn BIGINT)
  RETURN BIGINT;
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_SIRIUS_PIN);

  FUNCTION sirius_search (
    IN probe_handle BIGINT, IN corpus_handle BIGINT, IN probe_offset INT, IN probe_count INT, IN top_k INT,
    IN allow_newer_probes INT DEFAULT 0)
  RETURN VARCHAR(65535);
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_SIRIUS_SEARCH);

  FUNCTION sirius_search_batch (IN corpus_handle BIGINT, IN request LONGBLOB, IN top_k INT)
  RETURN VARCHAR(65535);
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_SIRIUS_SEARCH_BATCH);

  FUNCTION sirius_search_table (
    IN corpus_handle BIGINT, IN table_name VARCHAR(256), IN id_column VARCHAR(256), IN vector_column VARCHAR(256),
    IN snapshot_scn BIGINT, IN probe_count INT, IN top_k INT, IN allow_newer_probes INT DEFAULT 0)
  RETURN VARCHAR(65535);
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_SIRIUS_SEARCH_BATCH);

  FUNCTION sirius_unpin (IN relation_handle BIGINT)
  RETURN BIGINT;
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_SIRIUS_UNPIN);

  FUNCTION query_recall (
    IN     sql_query         LONGTEXT)
  RETURN FLOAT;
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_QUERY_RECALL);

  FUNCTION index_recall (
    IN     table_name        VARCHAR(65535),
    IN     index_name        VARCHAR(65535),
    IN     vectors           LONGTEXT DEFAULT NULL,
    IN     num_vectors       INT DEFAULT 25,
    IN     top_k             INT DEFAULT 10,
    IN     filter            LONGTEXT DEFAULT NULL,
    IN     parallel          INT DEFAULT 1,
    IN     parameters        VARCHAR(65535) DEFAULT NULL)
  RETURN FLOAT;
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_INDEX_RECALL);

  PROCEDURE do_set_attribute (
    IN     idx_name                VARCHAR(65535),
    IN     table_name              VARCHAR(65535),
    IN     item                    VARCHAR(65535),
    IN     value                   VARCHAR(65535)
  );
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_SET_ATTRIBUTE);

  PROCEDURE set_attribute(
    IN     idx_name                VARCHAR(65535),
    IN     table_name              VARCHAR(65535),
    IN     item                    VARCHAR(65535),
    IN     value                   VARCHAR(65535))
  BEGIN
    COMMIT;
    CALL do_set_attribute(idx_name, table_name, item, value);
  END;

  PROCEDURE do_trigger_async_task_with_database(
    IN     database_name     VARCHAR(65535),
    IN     task_type         VARCHAR(65535),
    IN     table_name        VARCHAR(65535),
    IN     index_name        VARCHAR(65535),
    IN     tablet_id         BIGINT
  );
  PRAGMA INTERFACE(C, DBMS_VECTOR_MYSQL_TRIGGER_ASYNC_TASK_WITH_DATABASE);

  PROCEDURE trigger_async_task(
    IN     database_name     VARCHAR(65535),
    IN     task_type         VARCHAR(65535),
    IN     table_name        VARCHAR(65535),
    IN     index_name        VARCHAR(65535),
    IN     tablet_id         BIGINT)
  BEGIN
    COMMIT;
    CALL do_trigger_async_task_with_database(database_name, task_type, table_name, index_name, tablet_id);
  END;

END dbms_vector;
