require "../spec_helper"

include Prism::DSL

# Gaps at the start, at the end and in the middle, so each strategy has a value
# to borrow on both sides.
private def gap_batch : Arrow::RecordBatch
  Arrow::RecordBatch.from_columns({
    v: Arrow::Int64Array.from_nullable([nil, 1_i64, nil, nil, 5_i64, nil]),
    s: Arrow::StringArray.from_nullable([nil, "a", nil, nil, "e", nil]),
  })
end

private def gap_frame : Prism::DataFrame
  Prism.from_arrow(gap_batch)
end

# The same rows in three chunks, and every chunk starts or ends with a null: a
# fill that only looks at the chunk in hand gives a different answer here.
private def chunked_gap_frame : Prism::DataFrame
  Prism.from_batches([gap_batch.slice(0, 2), gap_batch.slice(2, 2), gap_batch.slice(4, 2)])
end

private def nested_frame : Prism::DataFrame
  Prism.from_columns({
    list: Arrow::ListArray.from_iter_primitive(Int64, [[1_i64], nil, [3_i64]]).as(Arrow::ArrayBase),
  })
end

describe "Expr#fill_null(strategy:)" do
  it "carries the last valid value forward" do
    frame = gap_frame.with_column("filled", col("v").fill_null(strategy: :forward))

    frame["filled"].to_a.should eq([nil, 1_i64, 1_i64, 1_i64, 5_i64, 5_i64])
  end

  it "carries the next valid value backward" do
    frame = gap_frame.with_column("filled", col("v").fill_null(strategy: :backward))

    frame["filled"].to_a.should eq([1_i64, 1_i64, 5_i64, 5_i64, 5_i64, nil])
  end

  it "fills strings the same way" do
    frame = gap_frame.with_column("filled", col("s").fill_null(strategy: :backward))

    frame["filled"].to_a.should eq(["a", "a", "e", "e", "e", nil])
  end

  it "keeps the column's dtype" do
    filled = gap_frame.with_column("filled", col("v").fill_null(strategy: :forward))

    filled.schema.field_with_name("filled").data_type.should eq(Arrow::DataType.int64)
  end

  it "leaves a leading null null when filling forward" do
    frame = Prism.from_columns({v: Arrow::Int64Array.from_nullable([nil, nil, 3_i64])})

    frame.with_column("f", col("v").fill_null(strategy: :forward))["f"].to_a
      .should eq([nil, nil, 3_i64])
  end

  it "leaves a trailing null null when filling backward" do
    frame = Prism.from_columns({v: Arrow::Int64Array.from_nullable([nil, 3_i64, nil, nil])})

    # Only the nulls *before* a valid value can borrow one.
    frame.with_column("b", col("v").fill_null(strategy: :backward))["b"].to_a
      .should eq([3_i64, 3_i64, nil, nil])
  end
end

describe "fill_null(strategy:) across chunk boundaries" do
  it "carries forward from one chunk into the next" do
    filled = chunked_gap_frame.with_column("filled", col("v").fill_null(strategy: :forward))

    filled["filled"].to_a.should eq([nil, 1_i64, 1_i64, 1_i64, 5_i64, 5_i64])
    chunks = 0
    filled.each_batch { |_| chunks += 1 }
    chunks.should eq(3)
  end

  it "carries backward from one chunk into the previous" do
    filled = chunked_gap_frame.with_column("filled", col("v").fill_null(strategy: :backward))

    filled["filled"].to_a.should eq([1_i64, 1_i64, 5_i64, 5_i64, 5_i64, nil])
  end

  it "does not reset the carry on an all-null chunk" do
    batch = Arrow::RecordBatch.from_columns({
      v: Arrow::Int64Array.from_nullable([1_i64, nil, nil, nil, nil, 9_i64]),
    })
    frame = Prism.from_batches([batch.slice(0, 2), batch.slice(2, 2), batch.slice(4, 2)])

    filled = frame.with_column("f", col("v").fill_null(strategy: :forward))

    filled["f"].to_a.should eq([1_i64, 1_i64, 1_i64, 1_i64, 1_i64, 9_i64])
  end

  it "fills a computed operand across chunks" do
    frame = chunked_gap_frame

    forward = frame.with_column("f", (col("v") * lit(2_i64)).fill_null(strategy: :forward))
    forward["f"].to_a.should eq([nil, 2_i64, 2_i64, 2_i64, 10_i64, 10_i64])

    # `:backward` fills the operand's whole column, so a computed operand is
    # evaluated once per chunk instead of once per row.
    backward = frame.with_column("b", (col("v") * lit(2_i64)).fill_null(strategy: :backward))
    backward["b"].to_a.should eq([2_i64, 2_i64, 10_i64, 10_i64, 10_i64, nil])
  end

  it "keeps two strategies on one column apart" do
    filled = chunked_gap_frame.select(
      col("v").fill_null(strategy: :forward).alias("forward"),
      col("v").fill_null(strategy: :backward).alias("backward"),
    )

    filled["forward"].to_a.should eq([nil, 1_i64, 1_i64, 1_i64, 5_i64, 5_i64])
    filled["backward"].to_a.should eq([1_i64, 1_i64, 5_i64, 5_i64, 5_i64, nil])
  end

  it "fills inside a select and a filter's predicate" do
    selected = chunked_gap_frame.select(col("v").fill_null(strategy: :backward).alias("b"))
    selected["b"].to_a.should eq([1_i64, 1_i64, 5_i64, 5_i64, 5_i64, nil])

    kept = chunked_gap_frame.filter(col("v").fill_null(strategy: :forward) > lit(2_i64))
    kept["v"].to_a.should eq([5_i64, nil])
  end
end

describe "DataFrame#fill_null(strategy:)" do
  it "fills every column that has a kernel" do
    filled = gap_frame.fill_null(strategy: :forward)

    filled["v"].to_a.should eq([nil, 1_i64, 1_i64, 1_i64, 5_i64, 5_i64])
    filled["s"].to_a.should eq([nil, "a", "a", "a", "e", "e"])
  end

  it "leaves the schema alone" do
    gap_frame.fill_null(strategy: :backward).schema.should eq(gap_frame.schema)
  end

  it "leaves a column with no kernel untouched" do
    filled = nested_frame.fill_null(strategy: :forward)

    filled["list"].to_a.should eq([[1_i64], nil, [3_i64]])
    filled.schema.should eq(nested_frame.schema)
  end

  it "fills the dtype matrix, and only what the kernel registers" do
    frame = Prism.from_columns(SpecDtypes.columns.to_h)
    filled = frame.fill_null(strategy: :forward)

    unchanged = %w[null dict list fixed_list struct map]
    expected = SpecDtypes.columns.map(&.[0]).reject { |name| unchanged.includes?(name) }
    changed = SpecDtypes.columns.map(&.[0]).select do |name|
      frame[name].null_count != filled[name].null_count
    end

    changed.should eq(expected)
    changed.each do |name|
      # Row 1 held the null and row 0 is the value it borrows.
      filled[name].to_a[1].should eq(frame[name].to_a[0]), name
    end
  end
end

describe "Series#fill_null(strategy:)" do
  it "fills the whole column, across chunks" do
    series = chunked_gap_frame["v"]

    series.chunks.size.should eq(3)
    series.fill_null(strategy: :forward).to_a.should eq([nil, 1_i64, 1_i64, 1_i64, 5_i64, 5_i64])
    series.fill_null(strategy: :backward).to_a.should eq([1_i64, 1_i64, 5_i64, 5_i64, 5_i64, nil])
  end

  it "keeps the dtype and the chunks" do
    filled = chunked_gap_frame["v"].fill_null(strategy: :forward)

    filled.dtype.should eq(Arrow::DataType.int64)
    filled.chunks.size.should eq(3)
  end

  it "names a column with no kernel" do
    series = nested_frame["list"]

    expect_raises(Prism::DtypeError, /"list"/) { series.fill_null(strategy: :forward) }
  end

  it "names an unknown strategy" do
    expect_raises(ArgumentError, /:sideways/) { gap_frame["v"].fill_null(strategy: :sideways) }
  end
end

describe "LazyFrame#fill_null(strategy:)" do
  it "matches the eager verb on a chunked frame" do
    %i[forward backward].each do |strategy|
      lazy = chunked_gap_frame.lazy.fill_null(strategy: strategy)
      eager = chunked_gap_frame.fill_null(strategy: strategy)

      lazy.schema.should eq(eager.schema), strategy.to_s
      lazy.collect.to_arrow.should eq(eager.to_arrow), strategy.to_s
    end
  end

  it "rejects an unknown strategy when the plan is built" do
    expect_raises(ArgumentError, /:sideways/) do
      gap_frame.lazy.fill_null(strategy: :sideways)
    end
  end
end

describe "fill_null(strategy:) arguments" do
  it "rejects an unknown strategy on every surface" do
    expect_raises(ArgumentError, /:sideways/) { col("v").fill_null(strategy: :sideways) }
    expect_raises(ArgumentError, /:sideways/) { gap_frame.fill_null(strategy: :sideways) }
  end

  it "names a column with no kernel when the expression is typed" do
    expr = col("list").fill_null(strategy: :forward)

    expect_raises(Prism::DtypeError, /"list"/) do
      Prism.output_field(expr, "list", nested_frame.schema)
    end
  end
end

describe "fill_null(strategy:) on an empty frame" do
  it "keeps the schema and the zero rows" do
    empty = gap_frame.filter(col("v") > lit(100_i64))

    filled = empty.fill_null(strategy: :forward)

    filled.row_count.should eq(0)
    filled.schema.should eq(empty.schema)
  end
end

describe "fill_null(strategy:) nullability" do
  it "keeps a non-null column non-null" do
    frame = Prism.from_columns({v: Arrow::Int64Array.from_values([1_i64, 2_i64])})

    filled = frame.fill_null(strategy: :forward)

    filled.schema.field_with_name("v").nullable?.should be_false
    filled.lazy.fill_null(strategy: :forward).schema.field_with_name("v").nullable?.should be_false
  end

  it "keeps a nullable column nullable, since the ends can stay null" do
    filled = gap_frame.fill_null(strategy: :forward)

    filled.schema.field_with_name("v").nullable?.should be_true
    filled.lazy.fill_null(strategy: :forward).schema.field_with_name("v").nullable?.should be_true
  end
end

# The reference the two strategies are checked against: one row at a time, over
# the whole column, with no notion of a chunk.
private def reference_fill(values : Array(Prism::Value), forward : Bool) : Array(Prism::Value)
  filled = values.dup
  if forward
    last : Prism::Value = nil
    values.each_with_index do |value, index|
      if value.nil?
        filled[index] = last
      else
        last = value
      end
    end
  else
    following : Prism::Value = nil
    (values.size - 1).downto(0) do |index|
      value = values[index]
      if value.nil?
        filled[index] = following
      else
        following = value
      end
    end
  end
  filled
end

private def oracle_frame(values : Array(Int64?), rng : Random) : Prism::DataFrame
  batch = Arrow::RecordBatch.from_columns({v: Arrow::Int64Array.from_nullable(values)})
  size = values.size
  return Prism.from_arrow(batch) if size < 2

  # At least two chunks, cut where the nulls are — the boundaries are the point.
  first = 1 + rng.rand(size - 1)
  second = first + rng.rand(size - first + 1)
  batches = [batch.slice(0, first)]
  batches << batch.slice(first, second - first) if second > first
  batches << batch.slice(second, size - second) if size > second
  Prism.from_batches(batches)
end

describe "fill_null(strategy:) matches a row-at-a-time reference" do
  it "agrees with the reference on seeded frames, whatever the chunking" do
    rng = Random.new(2026)

    50.times do
      size = 1 + rng.rand(12)
      values = Array(Int64?).new(size) { rng.rand(3) == 0 ? nil : rng.rand(-9..9).to_i64 }
      frame = oracle_frame(values, rng)
      extracted = frame["v"].to_a

      frame.fill_null(strategy: :forward)["v"].to_a
        .should eq(reference_fill(extracted, forward: true))
      frame.fill_null(strategy: :backward)["v"].to_a
        .should eq(reference_fill(extracted, forward: false))
      frame["v"].fill_null(strategy: :forward).to_a
        .should eq(reference_fill(extracted, forward: true))
      frame["v"].fill_null(strategy: :backward).to_a
        .should eq(reference_fill(extracted, forward: false))
    end
  end
end
