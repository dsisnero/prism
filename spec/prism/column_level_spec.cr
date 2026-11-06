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
