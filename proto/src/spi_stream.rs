/// Initial response of [`SqlSessionSpi::execute_simple_stream`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SimpleStreamStart<'a> {
  /// Completed non-streaming outputs (small results, DDL/DML, COPY, multi-statement, or `plan_uses_ext`).
  Buffered(Vec<ExecOutput<'a>>),
  /// Streaming row set started; pull subsequent chunks via [`SqlSessionSpi::next_simple_chunk`].
  Streaming {
    /// Column descriptions emitted as `RowDescription`.
    col_li: Vec<crate::FieldDescription<'a>>,
    /// First chunk already encoded under the initial buffer threshold.
    first_row_li: Vec<crate::DataRowFieldList<'a>>,
  },
}

/// One chunk pulled from an active simple-query stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SimpleStreamChunk<'a> {
  /// Intermediate bounded chunk of rows.
  Rows(Vec<crate::DataRowFieldList<'a>>),
  /// Final chunk (possibly empty) together with the `CommandComplete` tag.
  End {
    /// Remaining rows of the stream.
    row_li: Vec<crate::DataRowFieldList<'a>>,
    /// Completion tag emitted as `CommandComplete`.
    cmd_tag: Cow<'a, str>,
  },
}
