require "../spec_helper"

include Prism::DSL

# `shift`, `diff` and `rank` read a whole column: the value at row *n* depends on
# rows the chunk may not hold. Every verb that evaluates expressions one batch at
# a time therefore consolidates a chunked input (`Expr#column_level?`), and a
# Parquet scan never receives one of these as a pushed-down predicate because the
# reader runs a predicate batch by batch.
#
# The bug this pins: each of these used to restart at every batch boundary, so a
# two-batch frame got `shift(1)` = `[nil, 10, nil, 30]` instead of
# `[nil, 10, 20, 30]`, and `rank` = `[1, 2, 1, 2]` instead of `[1, 2, 3, 4]`.
private def level_batch : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({
    "v" => Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64]),
    "k" => Arrow::StringArray.from_values(["a", "a", "b", "b"]),
  })
end

# One batch and the same rows split 2 + 2, so a verb's answer can be compared
# across the chunk boundary.
private def level_frames : Tuple(Prism::DataFrame, Prism::DataFrame)
  batch = level_batch
  {
    Prism.from_arrow(batch),
    Prism.from_batches([batch.slice(0, 2), batch.slice(2, 2)]),
  }
end

private def hstacked_batch : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({
    "v"     => Arrow::Int64Array.from_values([30_i64, 10_i64, 20_i64, 40_i64]),
    "price" => Arrow::Float64Array.from_values([1.0, 2.0, 3.0, 4.0]),
  })
end

private def assert_same_either_way(expr : Prism::Expr, *columns : String) : Nil
  one, chunked = level_frames
  eager = one.select(expr.alias("x"))
  split = chunked.select(expr.alias("x"))

  columns.each do |column|
    eager[column].to_a.should eq(split[column].to_a)
  end
  eager.schema.should eq(split.schema)
end

describe "Expr#column_level?" do
  it "is true for the nodes that read whole columns" do
    col("v").shift(1).column_level?.should be_true
    col("v").shift(-1).column_level?.should be_true
    col("v").diff.column_level?.should be_true
    col("v").rank.column_level?.should be_true
    (col("v") * 2_i64).shift(1).column_level?.should be_true
    col("v").shift(1).cast(Arrow::DataType.int32).column_level?.should be_true
  end

  it "is false for row-local expressions" do
    col("v").column_level?.should be_false
    (col("v") * 2_i64).column_level?.should be_false
    col("v").is_null.column_level?.should be_false
    Prism.lit(1_i64).column_level?.should be_false
  end

  it "is structural, so an alias keeps it" do
    col("v").shift(1).alias("x").column_level?.should be_true
  end
end

describe "column-level expressions on a chunked frame" do
  it "shifts across the chunk boundary" do
    assert_same_either_way(col("v").shift(1), "x")

    _, chunked = level_frames
    chunked.select(col("v").shift(1).alias("x"))["x"].to_a
      .should eq([nil, 10_i64, 20_i64, 30_i64])
  end

  it "shifts the other way too" do
    assert_same_either_way(col("v").shift(-2), "x")
  end

  it "diffs across the chunk boundary" do
    assert_same_either_way(col("v").diff, "x")

    _, chunked = level_frames
    chunked.select(col("v").diff.alias("x"))["x"].to_a
      .should eq([nil, 10_i64, 10_i64, 10_i64])
  end

  it "ranks the whole column, not each chunk" do
    assert_same_either_way(col("v").rank, "x")
    assert_same_either_way(col("v").rank(descending: true), "x")

    _, chunked = level_frames
    chunked.select(col("v").rank.alias("x"))["x"].to_a.should eq([1_u32, 2_u32, 3_u32, 4_u32])
  end

  it "ranks ties across the chunk boundary" do
    batch = Arrow::RecordBatch.from_columns({
      "v" => Arrow::Int64Array.from_values([3_i64, 1_i64, 3_i64, 1_i64]),
    })
    split = Prism.from_batches([batch.slice(0, 2), batch.slice(2, 2)])

    split.select(col("v").rank.alias("x"))["x"].to_a
      .should eq(Prism.from_arrow(batch).select(col("v").rank.alias("x"))["x"].to_a)
  end

  it "fills a new column through with_column" do
    one, chunked = level_frames
    eager = one.with_column("prev", col("v").shift(1))
    split = chunked.with_column("prev", col("v").shift(1))

    split["prev"].to_a.should eq(eager["prev"].to_a)
    split["prev"].to_a.should eq([nil, 10_i64, 20_i64, 30_i64])
  end

  it "filters on a shifted value" do
    one, chunked = level_frames

    eager = one.filter(col("v").shift(1) == lit(10_i64))
    split = chunked.filter(col("v").shift(1) == lit(10_i64))

    split["v"].to_a.should eq(eager["v"].to_a)
    split["v"].to_a.should eq([20_i64])
  end

  it "removes on a shifted value, keeping the nulls the shift opens" do
    one, chunked = level_frames

    eager = one.remove(col("v").shift(1) == lit(10_i64))
    split = chunked.remove(col("v").shift(1) == lit(10_i64))

    split["v"].to_a.should eq(eager["v"].to_a)
    split["v"].to_a.should eq([10_i64, 30_i64, 40_i64])
  end

  it "sorts by a shifted key" do
    one, chunked = level_frames

    eager = one.sort_by(col("v").shift(1).desc)
    split = chunked.sort_by(col("v").shift(1).desc)

    split["v"].to_a.should eq(eager["v"].to_a)
  end

  it "groups by a ranked key" do
    one, chunked = level_frames

    eager = one.group_by(col("v").rank.alias("r")).aggregate(n: col("v").count)
    split = chunked.group_by(col("v").rank.alias("r")).aggregate(n: col("v").count)

    split["r"].to_a.should eq(eager["r"].to_a)
    split["n"].to_a.should eq(eager["n"].to_a)
  end

  it "collapses to one batch, and keeps the chunking when nothing needs it" do
    _, chunked = level_frames

    chunked.select(col("v").shift(1).alias("x"))["x"].chunks.size.should eq(1)
    chunked.select((col("v") * 2_i64).alias("x"))["x"].chunks.size.should eq(2)
  end

  it "matches the eager verb through the lazy plan" do
    _, chunked = level_frames

    lazy = chunked.lazy
      .with_column("prev", col("v").shift(1))
      .filter(col("v").rank > lit(1_u64))
      .collect

    eager = chunked
      .with_column("prev", col("v").shift(1))
      .filter(col("v").rank > lit(1_u64))

    lazy["prev"].to_a.should eq(eager["prev"].to_a)
    lazy["v"].to_a.should eq(eager["v"].to_a)
  end

  # A pushed-down predicate runs inside the reader, one row group at a time, so a
  # column-level conjunct has to stay in the `Filter` node above the scan.
  it "keeps a shifted predicate out of the Parquet scan" do
    path = SpecPaths.temp("column_level.parquet")
    Prism.from_arrow(level_batch).write_parquet(path, row_group_size: 2)

    lazy = Prism.scan_parquet(path)
      .filter((col("v").shift(1) == lit(10_i64)) & (col("v") > lit(0_i64)))
      .collect

    # The row-local half still reaches the reader; the shifted half does not.
    plan = Prism.scan_parquet(path)
      .filter((col("v").shift(1) == lit(10_i64)) & (col("v") > lit(0_i64)))
      .explain
    plan.should contain("predicate: gt(col:v,lit:0)")
    plan.should_not contain("predicate: eq(shift")
    plan.should contain("Filter")

    lazy["v"].to_a.should eq([20_i64])

    # And the same rows as the eager path, which never sees a reader.
    Prism.read_parquet(path).filter(col("v").shift(1) == lit(10_i64))["v"].to_a
      .should eq([20_i64])
  end

  # The same rule one layer up: a filter or limit cannot move below a node that
  # computes a column-level expression, or the computation sees only the rows that
  # survived — a shift of a shorter column, a rank of a prefix.
  it "does not push a filter below a column-level projection" do
    batch = hstacked_batch
    split = Prism.from_batches([batch.slice(0, 2), batch.slice(2, 2)])

    eager = split
      .select(col("v"), col("v").shift(-1).alias("next"))
      .filter(col("v") != lit(20_i64))
    lazy = split.lazy
      .select(col("v"), col("v").shift(-1).alias("next"))
      .filter(col("v") != lit(20_i64))
      .collect

    lazy["next"].to_a.should eq(eager["next"].to_a)
    # `shift(-1)` reads the rows *after* the hole, so filtering first would give
    # `[10, 40, nil]` instead of the filtered whole-column answer.
    lazy["next"].to_a.should eq([10_i64, 20_i64, nil])
  end

  it "keeps a filter where it is when with_column is column-level" do
    _, chunked = level_frames

    eager = chunked
      .with_column("prev", col("v").shift(1))
      .filter(col("v") != lit(10_i64))
    lazy = chunked.lazy
      .with_column("prev", col("v").shift(1))
      .filter(col("v") != lit(10_i64))
      .collect

    lazy["prev"].to_a.should eq(eager["prev"].to_a)
    lazy["prev"].to_a.should eq([10_i64, 20_i64, 30_i64])
  end

  it "keeps a limit where it is when the projection is column-level" do
    batch = hstacked_batch
    split = Prism.from_batches([batch.slice(0, 2), batch.slice(2, 2)])

    eager = split.select(col("v"), col("v").rank.alias("r")).head(2)
    lazy = split.lazy.select(col("v"), col("v").rank.alias("r")).limit(2).collect

    lazy["r"].to_a.should eq(eager["r"].to_a)
    lazy["r"].to_a.should eq([3_u32, 1_u32])
  end

  # The guards must not disable pushdown generally: an ordinary filter still
  # reaches the scan.
  it "still pushes an ordinary filter into a row-local projection" do
    path = SpecPaths.temp("column_level.parquet")
    Prism.from_arrow(level_batch).write_parquet(path, row_group_size: 2)

    plan = Prism.scan_parquet(path)
      .select("v")
      .filter(col("v") > lit(10_i64))
      .explain

    plan.should contain("predicate: gt(col:v,lit:10)")
    plan.should_not contain("Filter")
  end
end

# The pre-rewrite lineage had a separate window-chunk spec. Its unique cases —
# nested windows, predicates over a strategy fill, and the seeded references —
# live here now, next to the nodes they exercise; the rest duplicated this file.

private def windowed_batch : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({
    "n" => Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64]),
  })
end

# Cuts the batch into chunks of the given lengths, so a boundary can sit exactly
# where a window has to cross it.
private def split_window(batch : Arrow::RecordBatch, lengths : Enumerable(Int32)) : Prism::DataFrame
  batches = [] of Arrow::RecordBatch
  offset = 0
  lengths.each do |length|
    batches << batch.slice(offset, length)
    offset += length
  end
  batches << batch.slice(offset, batch.num_rows - offset) if offset < batch.num_rows
  Prism.from_batches(batches)
end

private def windowed_frame : Prism::DataFrame
  split_window(windowed_batch, {2, 2, 2})
end

private def gap_batch : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({
    "n" => Arrow::Int64Array.from_nullable([nil, 1_i64, nil, nil, 5_i64, nil]),
  })
end

describe "strategy fill as a column-level expression" do
  it "carries across the chunk boundary" do
    frame = split_window(gap_batch, {2, 2, 2})

    frame.with_column("f", col("n").fill_null(strategy: :forward))["f"].to_a
      .should eq([nil, 1_i64, 1_i64, 1_i64, 5_i64, 5_i64])
    frame.with_column("b", col("n").fill_null(strategy: :backward))["b"].to_a
      .should eq([1_i64, 1_i64, 5_i64, 5_i64, 5_i64, nil])
  end

  it "fills a computed operand and keeps two strategies apart" do
    frame = split_window(gap_batch, {2, 2, 2})

    filled = frame.select(
      (col("n") * lit(2_i64)).fill_null(strategy: :forward).alias("forward"),
      (col("n") * lit(2_i64)).fill_null(strategy: :backward).alias("backward"),
    )

    filled["forward"].to_a.should eq([nil, 2_i64, 2_i64, 2_i64, 10_i64, 10_i64])
    filled["backward"].to_a.should eq([2_i64, 2_i64, 10_i64, 10_i64, 10_i64, nil])
  end

  it "fills inside a filter's predicate without changing the rows' values" do
    batch = Arrow::RecordBatch.from_columns({
      "n" => Arrow::Int64Array.from_nullable([nil, 2_i64, nil, 4_i64]),
    })
    frame = split_window(batch, {2, 2})

    kept = frame.filter(col("n").fill_null(strategy: :forward) > lit(1_i64))

    # Row 2's `n` is still null; only the predicate saw the filled value.
    kept["n"].to_a.should eq([2_i64, nil, 4_i64])
  end

  it "keeps the operand's dtype and nullability" do
    frame = windowed_frame
    field = Prism.output_field(col("n").fill_null(strategy: :forward), "f", frame.schema)

    field.data_type.should eq(Arrow::DataType.int64)
    field.nullable?.should eq(frame.schema.field_with_name("n").nullable?)
  end

  it "names a column the kernel cannot fill" do
    frame = Prism.from_columns({
      "l" => Arrow::ListArray.from_iter_primitive(Int64, [[1_i64], nil]).as(Arrow::ArrayBase),
    })

    expect_raises(Prism::DtypeError, /"l"/) do
      frame.with_column("f", col("l").fill_null(strategy: :forward))["f"].to_a
    end
  end
end

describe "windows over windowed expressions" do
  it "shifts a shift in the opposite direction" do
    windowed_frame.with_column("w", col("n").shift(1).shift(-1))["w"].to_a
      .should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, nil])
  end

  it "fills a shift and a diff" do
    windowed_frame.with_column("w", col("n").shift(1).fill_null(strategy: :backward))["w"].to_a
      .should eq([1_i64, 1_i64, 2_i64, 3_i64, 4_i64, 5_i64])

    windowed_frame.with_column("w", col("n").diff.fill_null(strategy: :forward))["w"].to_a
      .should eq([nil, 1_i64, 1_i64, 1_i64, 1_i64, 1_i64])
  end

  it "shifts a computed operand backwards" do
    windowed_frame.with_column("w", (col("n") * lit(10_i64)).shift(-1))["w"].to_a
      .should eq([20_i64, 30_i64, 40_i64, 50_i64, 60_i64, nil])
  end
end

# The references the windows are checked against: one row at a time, over the
# whole column, with no notion of a chunk.
private def reference_shift(source : Array(Prism::Value), offset : Int32) : Array(Prism::Value)
  size = source.size
  Array(Prism::Value).new(size) do |index|
    from = index - offset
    from >= 0 && from < size ? source[from] : nil
  end
end

private def seeded_frame(values : Array(Int64?), rng : Random) : Prism::DataFrame
  batch = Arrow::RecordBatch.from_columns({"n" => Arrow::Int64Array.from_nullable(values)})
  return Prism.from_arrow(batch) if values.size < 2

  cuts = [] of Int32
  remaining = values.size
  while remaining > 0
    take = 1 + rng.rand(Math.min(remaining, 3))
    cuts << take
    remaining -= take
  end
  split_window(batch, cuts)
end

describe "seeded windows" do
  it "shift matches a row-at-a-time reference, whatever the chunking" do
    rng = Random.new(41)

    50.times do
      size = 1 + rng.rand(10)
      source = Array(Int64?).new(size) { rng.rand(4) == 0 ? nil : rng.rand(-20..20).to_i64 }
      frame = seeded_frame(source, rng)
      extracted = frame["n"].to_a

      (-3..3).each do |offset|
        expected = reference_shift(extracted, offset)
        frame.with_column("w", col("n").shift(offset))["w"].to_a
          .should eq(expected), "shift(#{offset}) over #{size} rows"
      end
    end
  end

  it "rank matches the single-chunk answer, whatever the chunking" do
    rng = Random.new(42)

    50.times do
      size = 1 + rng.rand(10)
      source = Array(Int64?).new(size) { rng.rand(4) == 0 ? nil : rng.rand(-10..10).to_i64 }
      batch = Arrow::RecordBatch.from_columns({"n" => Arrow::Int64Array.from_nullable(source)})

      cuts = [] of Int32
      remaining = size
      while remaining > 0
        take = 1 + rng.rand(Math.min(remaining, 3))
        cuts << take
        remaining -= take
      end

      single = Prism.from_arrow(batch)
      chunked = split_window(batch, cuts)

      [col("n").rank, col("n").rank(descending: true)].each do |expression|
        expected = single.with_column("r", expression)["r"].to_a
        chunked.with_column("r", expression)["r"].to_a.should eq(expected), "rank over #{size} rows"
      end
    end
  end
end
