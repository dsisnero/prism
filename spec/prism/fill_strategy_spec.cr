require "../spec_helper"

# `fill_null(strategy:)` is the column-stateful form of `fill_null`: the answer
# at row *n* depends on the rest of the column, so it runs Arrow's
# `fill_null_forward`/`fill_null_backward` kernels over the whole column
# instead of building a `FillNull` expression per chunk (see
# `Prism::FillStrategy`). These specs pin the kernel's contract at the edges
# (a leading null survives `:forward`, a trailing null survives `:backward`),
# the carry across batch boundaries, and the dtype gate.
private def fill_frame : Prism::DataFrame
  Prism.from_columns({
    "id"   => Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64]),
    "v"    => Arrow::Float64Array.from_nullable([nil, 1.0, nil, nil, 2.0]),
    "s"    => Arrow::StringArray.from_nullable(["a", nil, nil, "d", nil]),
    "flag" => Arrow::BooleanArray.from_nullable([nil, true, nil, false, nil]),
  })
end

private def holes_series : Prism::Series
  Prism::Series.new(
    "v",
    [
      Arrow::Int64Array.from_nullable([nil, nil]),
      Arrow::Int64Array.from_nullable([1_i64, nil]),
      Arrow::Int64Array.from_nullable([nil, 2_i64]),
    ],
    Arrow::DataType.int64
  )
end

private def nested_column(values : Array(Array(Int64?)?)) : Arrow::ArrayBase
  Arrow::ListArray.from_iter_primitive(Int64, values).as(Arrow::ArrayBase)
end

describe "Prism::FillStrategy" do
  it "resolves the symbol and enum spellings" do
    Prism::FillStrategy.from(:forward).should eq(Prism::FillStrategy::Forward)
    Prism::FillStrategy.from(:backward).should eq(Prism::FillStrategy::Backward)
    Prism::FillStrategy.from(Prism::FillStrategy::Forward)
      .should eq(Prism::FillStrategy::Forward)
    Prism::FillStrategy::Backward.label.should eq("backward")
  end

  it "rejects a strategy it does not know" do
    expect_raises(ArgumentError, /unknown fill strategy :nearest/) do
      Prism::FillStrategy.from(:nearest)
    end
  end
end

describe "Series#fill_null(strategy:)" do
  it "carries the last valid value forward and leaves a leading null" do
    series = Prism::Series.new(
      "v",
      [Arrow::Int64Array.from_nullable([nil, 1_i64, nil, nil, 3_i64, nil])],
      Arrow::DataType.int64
    )

    series.fill_null(strategy: :forward).to_a.should eq([nil, 1_i64, 1_i64, 1_i64, 3_i64, 3_i64])
  end

  it "carries the next valid value backward and leaves a trailing null" do
    series = Prism::Series.new(
      "v",
      [Arrow::Int64Array.from_nullable([nil, 1_i64, nil, nil, 3_i64, nil])],
      Arrow::DataType.int64
    )

    series.fill_null(strategy: :backward).to_a.should eq([1_i64, 1_i64, 3_i64, 3_i64, 3_i64, nil])
  end

  it "carries the value across chunk boundaries" do
    holes_series.fill_null(strategy: :forward).to_a
      .should eq([nil, nil, 1_i64, 1_i64, 1_i64, 2_i64])
    holes_series.fill_null(strategy: :backward).to_a
      .should eq([1_i64, 1_i64, 1_i64, 2_i64, 2_i64, 2_i64])
  end

  it "keeps one output chunk per input chunk" do
    filled = holes_series.fill_null(strategy: Prism::FillStrategy::Forward)

    filled.chunks.size.should eq(3)
    filled.size.should eq(6)
    filled.dtype.should eq(Arrow::DataType.int64)
  end

  # A chunk with no rows must not reset the carry: the kernel returns it with the
  # incoming carry untouched.
  it "carries across an empty chunk" do
    series = Prism::Series.new(
      "v",
      [
        Arrow::Int64Array.from_nullable([1_i64, 2_i64]),
        Arrow::Int64Array.from_values([] of Int64),
        Arrow::Int64Array.from_nullable([nil, nil] of Int64?),
      ],
      Arrow::DataType.int64
    )

    series.fill_null(strategy: :forward).to_a.should eq([1_i64, 2_i64, 2_i64, 2_i64])
  end

  it "returns the series untouched when it holds no nulls" do
    series = Prism::Series.new(
      "v",
      [Arrow::Int64Array.from_values([1_i64, 2_i64])],
      Arrow::DataType.int64
    )

    series.fill_null(strategy: :forward).should be(series)
  end

  it "leaves an all-null column all null" do
    series = Prism::Series.new(
      "v",
      [Arrow::Int64Array.from_nullable([nil, nil] of Int64?)],
      Arrow::DataType.int64
    )

    series.fill_null(strategy: :forward).to_a.should eq([nil, nil])
    series.fill_null(strategy: :backward).to_a.should eq([nil, nil])
  end

  it "dispatches on the dtype rather than on a value" do
    frame = Prism.from_columns({
      "s" => Arrow::StringArray.from_nullable(["a", nil, nil]),
      "b" => Arrow::BooleanArray.from_nullable([nil, false, nil]),
      "t" => Arrow::PrimitiveArray(Int64)
        .from_nullable([0_i64, nil, 1_700_000_000_000_000_i64])
        .with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond))
        .as(Arrow::ArrayBase),
      "d" => Arrow::PrimitiveArray(Int128)
        .from_nullable([123_i128, nil, -456_i128])
        .with_data_type(Arrow::DataType.decimal128(10, 2))
        .as(Arrow::ArrayBase),
    })

    filled = frame.fill_null(strategy: :forward)

    filled["s"].to_a.should eq(["a", "a", "a"])
    filled["b"].to_a.should eq([nil, false, false])
    filled["t"].to_a.should eq([
      Time.unix(0),
      Time.unix(0),
      Time.unix(1_700_000_000),
    ])
    filled["d"].to_a.should eq([
      BigDecimal.new(123, 2),
      BigDecimal.new(123, 2),
      BigDecimal.new(-456, 2),
    ])
    filled.dtypes.should eq(frame.dtypes)
  end

  it "names the column when the dtype has no kernel" do
    array = nested_column([[1_i64], nil])
    series = Prism::Series.new("tags", [array], array.data_type)

    expect_raises(Prism::DtypeError, /"tags".*fill_null kernel/) do
      series.fill_null(strategy: :forward)
    end
  end
end

describe "DataFrame#fill_null(strategy:)" do
  it "fills every column in the strategy's direction" do
    frame = fill_frame

    forward = frame.fill_null(strategy: :forward)
    forward["v"].to_a.should eq([nil, 1.0, 1.0, 1.0, 2.0])
    forward["s"].to_a.should eq(["a", "a", "a", "d", "d"])
    forward["flag"].to_a.should eq([nil, true, true, false, false])
    forward["id"].to_a.should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64])

    backward = frame.fill_null(strategy: :backward)
    backward["v"].to_a.should eq([1.0, 1.0, 2.0, 2.0, 2.0])
    backward["s"].to_a.should eq(["a", "d", "d", "d", nil])
    backward["flag"].to_a.should eq([true, true, false, false, nil])
  end

  it "carries across the frame's batches" do
    batch = fill_frame.to_arrow
    chunked = Prism.from_batches([
      batch.slice(0, 2),
      batch.slice(2, 1),
      batch.slice(3, 2),
    ])

    filled = chunked.fill_null(strategy: :forward)

    filled["v"].to_a.should eq([nil, 1.0, 1.0, 1.0, 2.0])
    filled["s"].to_a.should eq(["a", "a", "a", "d", "d"])
    filled["s"].chunks.size.should eq(3)
  end

  # Leading nulls survive `:forward` and trailing nulls survive `:backward`, so
  # the verb cannot promise a non-null column: the flag is data, not schema.
  it "leaves dtypes and nullability alone" do
    frame = fill_frame
    filled = frame.fill_null(strategy: :forward)

    filled.dtypes.should eq(frame.dtypes)
    filled.schema.fields.map(&.nullable?).should eq(frame.schema.fields.map(&.nullable?))
  end

  it "returns the frame untouched when nothing is null" do
    frame = Prism.from_columns({
      "i" => Arrow::Int64Array.from_values([1_i64, 2_i64]),
    })

    frame.fill_null(strategy: :backward).should be(frame)
  end

  it "skips nested columns that hold no nulls" do
    frame = Prism.from_columns({
      "tags" => nested_column([[1_i64], [2_i64]]),
      "v"    => Arrow::Int64Array.from_nullable([1_i64, nil]),
    })

    filled = frame.fill_null(strategy: :forward)

    filled["tags"].to_a.should eq([[1_i64], [2_i64]])
    filled["v"].to_a.should eq([1_i64, 1_i64])
  end

  it "names a nested column that does have nulls" do
    frame = Prism.from_columns({
      "tags" => nested_column([[1_i64], nil]),
      "v"    => Arrow::Int64Array.from_nullable([1_i64, nil]),
    })

    expect_raises(Prism::DtypeError, /"tags".*fill_null kernel/) do
      frame.fill_null(strategy: :forward)
    end
  end

  it "names a dictionary column that does have nulls" do
    frame = Prism.from_columns({
      "d" => Arrow::DictionaryArray(Int32).from_options(["x", nil]).as(Arrow::ArrayBase),
    })

    expect_raises(Prism::DtypeError, /"d".*fill_null kernel/) do
      frame.fill_null(strategy: :backward)
    end
  end

  # A dictionary can decode to a null through a code that points at a null value,
  # with no null bit anywhere in the keys. The skip test has to ask for *logical*
  # nulls, or this column would be silently left with its hole.
  it "catches a dictionary null that comes from its values, not its keys" do
    keys = Arrow::PrimitiveArray(Int32).from_values([0_i32, 1_i32])
    values = Arrow::StringArray.from_nullable(["x", nil]).as(Arrow::ArrayBase)
    dictionary = Arrow::DictionaryArray(Int32).new(
      Arrow::DataType.dictionary(Arrow::DataType.int32, Arrow::DataType.utf8),
      keys,
      values,
    ).as(Arrow::ArrayBase)

    dictionary.null_count.should eq(0)
    dictionary.logical_null_count.should eq(1)

    frame = Prism.from_columns({"d" => dictionary})
    expect_raises(Prism::DtypeError, /"d".*fill_null kernel/) do
      frame.fill_null(strategy: :forward)
    end
  end

  it "accepts a zero-row frame with a nested column" do
    frame = Prism.from_columns({
      "tags" => nested_column([] of Array(Int64?)?),
    })

    frame.fill_null(strategy: :forward).row_count.should eq(0)
  end

  it "rejects an unknown strategy" do
    expect_raises(ArgumentError, /unknown fill strategy :nearest/) do
      fill_frame.fill_null(strategy: :nearest)
    end
  end
end

describe "LazyFrame#fill_null(strategy:)" do
  it "matches the eager verb, chunking included" do
    batch = fill_frame.to_arrow
    chunked = Prism.from_batches([
      batch.slice(0, 2),
      batch.slice(2, 3),
    ])

    eager = chunked.fill_null(strategy: :backward)
    lazy = chunked.lazy.fill_null(strategy: :backward).collect

    lazy["v"].to_a.should eq(eager["v"].to_a)
    lazy["s"].to_a.should eq(eager["s"].to_a)
    lazy["flag"].to_a.should eq(eager["flag"].to_a)
    lazy.schema.should eq(eager.schema)
  end

  it "plans a FillNull node and keeps it through the optimizer" do
    plan = fill_frame.lazy.fill_null(strategy: :forward).explain

    plan.should contain("FillNull forward")
    plan.should contain("ScanBatches")
  end

  it "resolves the strategy at plan time" do
    expect_raises(ArgumentError, /unknown fill strategy :nearest/) do
      fill_frame.lazy.fill_null(strategy: :nearest)
    end
  end

  # The node must let the projection requirement through, or a scan below it
  # would read every column. This is the one optimizer case `Plan::FillNull`
  # needs; the limit case above pins the pushdown it deliberately refuses.
  it "prunes the scan below a fill" do
    path = SpecPaths.temp("fill_strategy.parquet")
    fill_frame.write_parquet(path)

    plan = Prism.scan_parquet(path)
      .fill_null(strategy: :forward)
      .select("v")
      .explain

    plan.should contain("projection: [v]")
  end

  # `:backward` reads rows after the window, so a limit must stay above the
  # fill rather than being pushed into the scan.
  it "does not push a limit below a backward fill" do
    plan = fill_frame.lazy
      .fill_null(strategy: :backward)
      .limit(2)
      .explain

    plan.should contain("Limit offset=0 count=2")
    plan.should contain("FillNull backward")
    plan.index("Limit").not_nil!.should be < plan.index("FillNull").not_nil!
  end
end
