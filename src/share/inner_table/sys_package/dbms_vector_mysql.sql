CREATE OR REPLACE PACKAGE dbms_vector AUTHID CURRENT_USER

  PROCEDURE refresh_index(
    IN     idx_name               VARCHAR(65535),
    IN     table_name             VARCHAR(65535),
    IN     idx_vector_col         VARCHAR(65535) DEFAULT NULL,
    IN     refresh_threshold      INT DEFAULT 10000,
    IN     refresh_type           VARCHAR(65535) DEFAULT NULL);

  PROCEDURE rebuild_index(
    IN     idx_name                VARCHAR(65535),
    IN     table_name              VARCHAR(65535),
    IN     idx_vector_col          VARCHAR(65535) DEFAULT NULL,
    IN     delta_rate_threshold    FLOAT DEFAULT 0.2,
    IN     idx_organization        VARCHAR(65535) DEFAULT NULL,
    IN     idx_distance_metrics    VARCHAR(65535) DEFAULT 'EUCLIDEAN',
    IN     idx_parameters          LONGTEXT DEFAULT NULL,
    IN     idx_parallel_creation   INT DEFAULT 1);

  PROCEDURE flush_index(
    IN     table_name             VARCHAR(65535),
    IN     idx_name               VARCHAR(65535));

  PROCEDURE compact_index(
    IN     table_name             VARCHAR(65535),
    IN     idx_name               VARCHAR(65535));

  PROCEDURE alter_index_params(
    IN     idx_name               VARCHAR(65535),
    IN     table_name             VARCHAR(65535),
    IN     idx_parameters         LONGTEXT,
    IN     idx_parallel_build     INT DEFAULT 0);

  PROCEDURE refresh_index_inner(
    IN     idx_table_id           BIGINT,
    IN     refresh_threshold      INT DEFAULT 10000,
    IN     refresh_type           VARCHAR(65535) DEFAULT NULL);

  PROCEDURE rebuild_index_inner(
    IN     idx_table_id            BIGINT,
    IN     delta_rate_threshold    FLOAT DEFAULT 0.2,
    IN     idx_organization        VARCHAR(65535) DEFAULT NULL,
    IN     idx_distance_metrics    VARCHAR(65535) DEFAULT 'EUCLIDEAN',
    IN     idx_parameters          LONGTEXT DEFAULT NULL,
    IN     idx_parallel_creation   INT DEFAULT 1);

  FUNCTION index_vector_memory_advisor (
    IN     idx_type           VARCHAR(65535),
    IN     num_vectors        BIGINT UNSIGNED,
    IN     dim_count          INT UNSIGNED,
    IN     dim_type           VARCHAR(65535) DEFAULT 'FLOAT32',
    IN     idx_parameters     LONGTEXT DEFAULT NULL,
    IN     max_tablet_vectors BIGINT UNSIGNED DEFAULT 0)
  RETURN VARCHAR(65535);

  FUNCTION index_vector_memory_estimate (
    IN     table_name        VARCHAR(65535),
    IN     column_name       VARCHAR(65535),
    IN     idx_type          VARCHAR(65535),
    IN     idx_parameters    LONGTEXT DEFAULT NULL)
  RETURN VARCHAR(65535);

  PROCEDURE set_attribute(
    IN     idx_name                VARCHAR(65535),
    IN     table_name              VARCHAR(65535),
    IN     item                    VARCHAR(65535),
    IN     value                   VARCHAR(65535));

  FUNCTION sirius_topk (
    IN probe_table VARCHAR(256), IN probe_id_column VARCHAR(256), IN probe_vector_column VARCHAR(256),
    IN corpus_table VARCHAR(256), IN corpus_id_column VARCHAR(256), IN corpus_vector_column VARCHAR(256),
    IN probe_limit INT, IN top_k INT, IN pack_tile_rows INT DEFAULT 0)
  RETURN VARCHAR(65535);

  FUNCTION sirius_pin (
    IN table_name VARCHAR(256), IN id_column VARCHAR(256), IN vector_column VARCHAR(256), IN snapshot_scn BIGINT)
  RETURN BIGINT;

  FUNCTION sirius_search (
    IN probe_handle BIGINT, IN corpus_handle BIGINT, IN probe_offset INT, IN probe_count INT, IN top_k INT,
    IN allow_newer_probes INT DEFAULT 0)
  RETURN VARCHAR(65535);

  FUNCTION sirius_search_batch (IN corpus_handle BIGINT, IN request LONGBLOB, IN top_k INT)
  RETURN VARCHAR(65535);

  FUNCTION sirius_search_table (
    IN corpus_handle BIGINT, IN table_name VARCHAR(256), IN id_column VARCHAR(256), IN vector_column VARCHAR(256),
    IN snapshot_scn BIGINT, IN probe_count INT, IN top_k INT, IN allow_newer_probes INT DEFAULT 0)
  RETURN VARCHAR(65535);

  FUNCTION sirius_unpin (IN relation_handle BIGINT)
  RETURN BIGINT;

  FUNCTION query_recall (
    IN     sql_query         LONGTEXT)
  RETURN FLOAT;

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

  PROCEDURE trigger_async_task(
    IN     database_name     VARCHAR(65535),
    IN     task_type         VARCHAR(65535),
    IN     table_name        VARCHAR(65535),
    IN     index_name        VARCHAR(65535),
    IN     tablet_id         BIGINT);

END dbms_vector;
