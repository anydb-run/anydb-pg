//! Issue 50 integration tests: top-down column pruning, late materialization,
//! wide HashAgg + DistinctSet, linear DFA regexes, and multilingual `'auto'` FTS GIN pushdown.

use std::error;

use anydb_base::{Oid, TimeoutBudget};
use anydb_pg_engine::{EmbedSqlSession, QueryOutcome};
use anydb_pg_proto::{BindReq, ExecOutput, SqlSessionSpi};
use anydb_pg_engine::AnyDbConfig;
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::support;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: anydb_pg_proto::PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

#[test]
fn olap_pruning_late_mat_wide_agg_distinct_and_regex() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE TABLE hits (
            id int8 PRIMARY KEY,
            k int4,
            tag text,
            u text,
            c01 int4, c02 int4, c03 int4, c04 int4, c05 int4,
            c06 int4, c07 int4, c08 int4, c09 int4, c10 int4,
            c11 int4, c12 int4, c13 int4, c14 int4, c15 int4,
            c16 int4, c17 int4, c18 int4, c19 int4, c20 int4,
            pad text
          )",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO hits VALUES
            (1, 10, 'alpha', 'http://ex.com/a', 1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1, 'p1'),
            (2, 10, 'alpha', 'http://ex.com/b', 2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2, 'p2'),
            (3, 20, 'beta',  'http://ex.org/a', 3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3, 'p3'),
            (4, 20, 'beta',  'http://ex.org/a', 4,4,4,4,4,4,4,4,4,4,4,4,4,4,4,4,4,4,4,4, 'p4'),
            (5, NULL, NULL,  NULL,              5,5,5,5,5,5,5,5,5,5,5,5,5,5,5,5,5,5,5,5, 'p5')",
        )
        .await,
    )?;

    let cnt = sql(session.execute("SELECT COUNT(*) FROM hits").await)?;
    assert_eq!(cell(&cnt, 0, 0), "5");

    // Late materialization + pruning over wide row.
    let filt = sql(
      session
        .execute("SELECT id, pad FROM hits WHERE k = 20 ORDER BY id DESC LIMIT 1")
        .await,
    )?;
    assert_eq!(filt.row_li.len(), 1);
    assert_eq!(cell(&filt, 0, 0), "4");
    assert_eq!(cell(&filt, 0, 1), "p4");

    // Wide 20-aggregate query exercising shared per-row Datum view + DistinctSet.
    let wide_agg = sql(
      session
        .execute(
          "SELECT k, COUNT(DISTINCT u),
                  SUM(c01), SUM(c02), SUM(c03), SUM(c04), SUM(c05),
                  SUM(c06), SUM(c07), SUM(c08), SUM(c09), SUM(c10),
                  SUM(c11), SUM(c12), SUM(c13), SUM(c14), SUM(c15),
                  SUM(c16), SUM(c17), SUM(c18), SUM(c19), SUM(c20)
           FROM hits
           GROUP BY k
           ORDER BY k ASC NULLS LAST",
        )
        .await,
    )?;
    assert_eq!(wide_agg.row_li.len(), 3);
    assert_eq!(cell(&wide_agg, 0, 0), "10");
    assert_eq!(cell(&wide_agg, 0, 1), "2");
    assert_eq!(cell(&wide_agg, 0, 2), "3");
    assert_eq!(cell(&wide_agg, 1, 0), "20");
    assert_eq!(cell(&wide_agg, 1, 1), "1");
    assert_eq!(cell(&wide_agg, 1, 21), "7");
    assert_eq!(cell(&wide_agg, 2, 0), "NULL");
    assert_eq!(cell(&wide_agg, 2, 1), "0");

    // Single text GROUP BY + DFA/fancy regexes.
    let rx = sql(
      session
        .execute(
          "SELECT tag, regexp_replace(u, '^https?://([^/]+).*', '\\1')
           FROM hits
           WHERE u ~ '^http://ex\\.(com|org)/'
             AND regexp_like(u, 'ex(?=\\.(com|org))')
           GROUP BY tag, regexp_replace(u, '^https?://([^/]+).*', '\\1')
           ORDER BY tag",
        )
        .await,
    )?;
    assert_eq!(rx.row_li.len(), 2);
    assert_eq!(cell(&rx, 0, 0), "alpha");
    assert_eq!(cell(&rx, 0, 1), "ex.com");
    assert_eq!(cell(&rx, 1, 0), "beta");
    assert_eq!(cell(&rx, 1, 1), "ex.org");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn multilingual_fts_gin_pushdown_matches_seq_scan_with_params_and_self_join() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE TABLE docs_gin (id int8 PRIMARY KEY, lang text, body text, pad text)",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "CREATE TABLE docs_seq (id int8 PRIMARY KEY, lang text, body text, pad text)",
        )
        .await,
    )?;
    sql(
      session
        .execute("CREATE INDEX idx_docs_gin_auto ON docs_gin USING gin (to_tsvector('auto', body))")
        .await,
    )?;

    let insert_sql = "INSERT INTO docs_gin VALUES
      (1, 'en', 'Distributed PostgreSQL storage engine running on TiKV nodes', 'a'),
      (2, 'zh', '分布式数据库引擎支持中文分词检索与全文索引加速', 'b'),
      (3, 'mix', 'TiKV 分布式事务与 Rust vectorized query execution', 'c'),
      (4, 'en', 'Vectorized OLAP aggregation and running runners', 'd')";
    sql(session.execute(insert_sql).await)?;
    sql(
      session
        .execute(&insert_sql.replace("docs_gin", "docs_seq"))
        .await,
    )?;

    // 1. Literal 'auto' English stemming (`running` matches `runners`).
    let gin_en = sql(
      session
        .execute(
          "SELECT id FROM docs_gin WHERE to_tsvector('auto', body) @@ to_tsquery('auto', 'runner') ORDER BY id",
        )
        .await,
    )?;
    let seq_en = sql(
      session
        .execute(
          "SELECT id FROM docs_seq WHERE to_tsvector('auto', body) @@ to_tsquery('auto', 'runner') ORDER BY id",
        )
        .await,
    )?;
    assert_eq!(gin_en.row_li, seq_en.row_li);
    assert_eq!(gin_en.row_li.len(), 1);
    assert_eq!(cell(&gin_en, 0, 0), "4");

    let gin_run = sql(
      session
        .execute(
          "SELECT id FROM docs_gin WHERE to_tsvector('auto', body) @@ to_tsquery('auto', 'running') ORDER BY id",
        )
        .await,
    )?;
    let seq_run = sql(
      session
        .execute(
          "SELECT id FROM docs_seq WHERE to_tsvector('auto', body) @@ to_tsquery('auto', 'running') ORDER BY id",
        )
        .await,
    )?;
    assert_eq!(gin_run.row_li, seq_run.row_li);
    assert_eq!(gin_run.row_li.len(), 2);

    // 2. CJK segmentation with `$1` parameter via extended query (`parse` / `bind` / `execute_portal`).
    let mut spi_session = EmbedSqlSession::new(instance.engine_handle(), session.auth().clone());
    let abort = AbortSource::new();
    sql(
      spi_session
        .parse("s_gin", "SELECT id FROM docs_gin WHERE to_tsvector('auto', body) @@ plainto_tsquery('auto', $1) ORDER BY id", &[Oid::new(25)], TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    sql(
      spi_session
        .bind(BindReq {
          portal: "p_gin",
          stmt: "s_gin",
          param_format_li: &[],
          param_val_li: &[Some("全文索引".as_bytes())],
          result_format_li: &[],
        })
        .await,
    )?;
    let gin_zh = sql(
      spi_session
        .execute_portal("p_gin", 0, TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    let gin_rows = match gin_zh {
      ExecOutput::RowSet(g) => {
        assert_eq!(g.row_li.len(), 1);
        assert_eq!(g.row_li[0][0], Some(b"2".as_slice()));
        g.row_li.len()
      }
      other => panic!("expected row set, got {other:?}"),
    };
    sql(
      spi_session
        .parse("s_seq", "SELECT id FROM docs_seq WHERE to_tsvector('auto', body) @@ plainto_tsquery('auto', $1) ORDER BY id", &[Oid::new(25)], TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    sql(
      spi_session
        .bind(BindReq {
          portal: "p_seq",
          stmt: "s_seq",
          param_format_li: &[],
          param_val_li: &[Some("全文索引".as_bytes())],
          result_format_li: &[],
        })
        .await,
    )?;
    let seq_zh = sql(
      spi_session
        .execute_portal("p_seq", 0, TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    match seq_zh {
      ExecOutput::RowSet(s) => {
        assert_eq!(s.row_li.len(), gin_rows);
        assert_eq!(s.row_li[0][0], Some(b"2".as_slice()));
      }
      other => panic!("expected row set, got {other:?}"),
    }

    // 3. Self-join with independent FTS predicates on two aliases (`PlanId`-keyed `gin_cand_map`).
    let self_gin = sql(
      session
        .execute(
          "SELECT a.id, b.id
           FROM docs_gin a JOIN docs_gin b ON a.id < b.id
           WHERE to_tsvector('auto', a.body) @@ to_tsquery('auto', 'PostgreSQL')
             AND to_tsvector('auto', b.body) @@ to_tsquery('auto', 'OLAP')
           ORDER BY a.id, b.id",
        )
        .await,
    )?;
    let self_seq = sql(
      session
        .execute(
          "SELECT a.id, b.id
           FROM docs_seq a JOIN docs_seq b ON a.id < b.id
           WHERE to_tsvector('auto', a.body) @@ to_tsquery('auto', 'PostgreSQL')
             AND to_tsvector('auto', b.body) @@ to_tsquery('auto', 'OLAP')
           ORDER BY a.id, b.id",
        )
        .await,
    )?;
    assert_eq!(self_gin.row_li, self_seq.row_li);
    assert_eq!(self_gin.row_li.len(), 1);
    assert_eq!(cell(&self_gin, 0, 0), "1");
    assert_eq!(cell(&self_gin, 0, 1), "4");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn composite_pk_disjunctive_tuple_in_and_dml_ranges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let mut session = instance.session()?;

    sql(
      session
        .execute(
          "CREATE TABLE order_line (
            w_id int4 NOT NULL,
            d_id int4 NOT NULL,
            o_id int4 NOT NULL,
            ol_num int4 NOT NULL,
            amount int4 NOT NULL,
            status text NOT NULL,
            PRIMARY KEY (w_id, d_id, o_id, ol_num)
          )",
        )
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO order_line VALUES
            (1, 1, 10, 1, 100, 'N'),
            (1, 1, 10, 2, 150, 'N'),
            (1, 1, 11, 1, 200, 'N'),
            (1, 2, 20, 1, 300, 'N'),
            (1, 2, 20, 2, 350, 'N'),
            (2, 1, 10, 1, 900, 'N')",
        )
        .await,
    )?;

    // 1. Literal tuple IN across 3-of-4 PK prefix columns.
    let agg = sql(
      session
        .execute(
          "SELECT d_id, SUM(amount)
           FROM order_line
           WHERE (w_id, d_id, o_id) IN ((1, 1, 10), (1, 2, 20))
           GROUP BY d_id
           ORDER BY d_id",
        )
        .await,
    )?;
    assert_eq!(agg.row_li.len(), 2);
    assert_eq!(cell(&agg, 0, 0), "1");
    assert_eq!(cell(&agg, 0, 1), "250");
    assert_eq!(cell(&agg, 1, 0), "2");
    assert_eq!(cell(&agg, 1, 1), "650");

    // 2. Parameterized tuple IN ($1..$6).
    let mut spi = EmbedSqlSession::new(instance.engine_handle(), session.auth().clone());
    let abort = AbortSource::new();
    sql(
      spi
        .parse("s_tuple_in", "SELECT SUM(amount) FROM order_line WHERE (w_id, d_id, o_id) IN (($1, $2, $3), ($4, $5, $6))", &[
            Oid::new(23),
            Oid::new(23),
            Oid::new(23),
            Oid::new(23),
            Oid::new(23),
            Oid::new(23),
          ], TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    sql(
      spi
        .bind(BindReq {
          portal: "p_tuple_in",
          stmt: "s_tuple_in",
          param_format_li: &[],
          param_val_li: &[
            Some(b"1".as_slice()),
            Some(b"1".as_slice()),
            Some(b"10".as_slice()),
            Some(b"1".as_slice()),
            Some(b"2".as_slice()),
            Some(b"20".as_slice()),
          ],
          result_format_li: &[],
        })
        .await,
    )?;
    let param_out = sql(
      spi
        .execute_portal("p_tuple_in", 0, TimeoutBudget::empty(), &abort.token())
        .await,
    )?;
    match param_out {
      ExecOutput::RowSet(rows) => {
        assert_eq!(rows.row_li.len(), 1);
        assert_eq!(rows.row_li[0][0], Some(b"900".as_slice()));
      }
      other => panic!("expected row set, got {other:?}"),
    }

    // 3. NULL branch handling: (1, 1, NULL) skips cleanly while valid branch matches.
    let null_mix = sql(
      session
        .execute(
          "SELECT ol_num FROM order_line
           WHERE (w_id, d_id, o_id) IN ((1, 1, NULL), (1, 2, 20))
           ORDER BY ol_num",
        )
        .await,
    )?;
    assert_eq!(null_mix.row_li.len(), 2);
    assert_eq!(cell(&null_mix, 0, 0), "1");
    assert_eq!(cell(&null_mix, 1, 0), "2");

    let null_only = sql(
      session
        .execute(
          "SELECT ol_num FROM order_line WHERE (w_id, d_id, o_id) IN ((1, 1, NULL))",
        )
        .await,
    )?;
    assert!(null_only.row_li.is_empty());

    // 4. Overlapping OR branches merge cleanly with zero duplicate rows.
    let overlap = sql(
      session
        .execute(
          "SELECT w_id, d_id, o_id, ol_num FROM order_line
           WHERE (w_id = 1 AND d_id = 1) OR (w_id = 1 AND d_id = 1 AND o_id = 10)
           ORDER BY o_id, ol_num",
        )
        .await,
    )?;
    assert_eq!(overlap.row_li.len(), 3);
    assert_eq!(cell(&overlap, 0, 2), "10");
    assert_eq!(cell(&overlap, 1, 2), "10");
    assert_eq!(cell(&overlap, 2, 2), "11");

    // 5. UPDATE & DELETE via disjunctive composite PK prefix range scans.
    let upd = sql(
      session
        .execute(
          "UPDATE order_line SET status = 'D'
           WHERE (w_id, d_id, o_id) IN ((1, 1, 10), (1, 2, 20))",
        )
        .await,
    )?;
    assert_eq!(upd.tag, "UPDATE 4");

    let del = sql(
      session
        .execute(
          "DELETE FROM order_line
           WHERE (w_id, d_id, o_id) IN ((1, 1, 10), (1, 2, 20))",
        )
        .await,
    )?;
    assert_eq!(del.tag, "DELETE 4");

    let rem = sql(session.execute("SELECT COUNT(*), SUM(amount) FROM order_line").await)?;
    assert_eq!(cell(&rem, 0, 0), "2");
    assert_eq!(cell(&rem, 0, 1), "1100");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
