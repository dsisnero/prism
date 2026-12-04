require "../spec_helper"

include Prism::DSL

# The chunk-boundary matrix.
#
# A frame is a list of Arrow batches, so every verb either maps over them
# element-wise or collapses them first. Both kinds have to answer exactly what
# one batch of the same rows answers — a chunk boundary must never be visible.
# The matrix asks the same questions of three chunkings of one table (one batch,
# three two-row batches, six one-row batches), of a chunking with zero-row
# batches mixed in, and of the columns as `Series`; a difference is a bug at a
# boundary.
#
# The second half pins what happens when batches disagree about nullability.
# `Arrow::RecordBatch.from_columns` infers a field's flag from the data, so a
# chunk with no nulls declares a non-null field even when another chunk of the
# same column has nulls. Nullability is an upper bound, not an identity: the
# frame unions the flags when it stacks batches or frames, and restamps a
# stricter batch to the looser schema. A batch that may carry nulls under a
# non-null field is still refused, with the column named.

private def chunk_schema : Arrow::Schema
  Arrow::Schema.new([
    Arrow::Field.new("a", Arrow::DataType.int64, true),
    Arrow::Field.new("b", Arrow::DataType.utf8, true),
    Arrow::Field.new("c", Arrow::DataType.float64, true),
  ])
end

# The table: a nullable integer, a nullable string and a nullable float, with
# nulls in different rows so a verb that skips one column's nulls is visible.
private def chunk_rows : Array(Tuple(Int64?, String?, Float64?))
  [
    {3_i64, "c", 1.5},
    {nil, "a", nil},
    {1_i64, nil, -2.0},
    {2_i64, "b", 0.0},
    {nil, "e", 3.25},
    {1_i64, "a", nil},
  ]
end

private def empty_rows : Array(Tuple(Int64?, String?, Float64?))
  [] of Tuple(Int64?, String?, Float64?)
end

# One batch with an explicitly nullable schema, so a chunk that happens to hold
# no nulls still declares a nullable field (the reader path, not the
# `from_columns` inference path).
private def chunk_batch(rows : Array(Tuple(Int64?, String?, Float64?))) : Arrow::RecordBatch
  Arrow::RecordBatch.try_new(chunk_schema, [
    Arrow::PrimitiveArray(Int64).from_nullable(rows.map(&.[0])).as(Arrow::ArrayBase),
    Arrow::StringArray.from_nullable(rows.map(&.[1])).as(Arrow::ArrayBase),
    Arrow::PrimitiveArray(Float64).from_nullable(rows.map(&.[2])).as(Arrow::ArrayBase),
  ])
end

private def chunk_frames : Array(Prism::DataFrame)
  rows = chunk_rows
  [
    Prism.from_batches([chunk_batch(rows)]),
    Prism.from_batches([
      chunk_batch(rows[0, 2]),
      chunk_batch(rows[2, 2]),
      chunk_batch(rows[4, 2]),
    ]),
    Prism.from_batches(rows.map { |row| chunk_batch([row]) }),
  ]
end

# The same rows with zero-row batches at the start, in the middle and at the end.
private def gapped_frame : Prism::DataFrame
  rows = chunk_rows
  Prism.from_batches([
    chunk_batch(empty_rows),
    chunk_batch(rows[0, 1]),
    chunk_batch(empty_rows),
    chunk_batch(rows[1, 2]),
    chunk_batch(rows[3, 3]),
    chunk_batch(empty_rows),
  ])
end

# Runs the block against every chunking and fails the case whose answer differs
# from the one-batch frame's, with the value that differed.
private def expect_parity(label : String, & : Prism::DataFrame -> T) : Nil forall T
  frames = chunk_frames
  expected = yield frames.first

  frames.each do |frame|
    yield(frame).should eq(expected), label
  end
end

# The answer, or the refusal, as a string: a chunk boundary must not change
# which errors a verb raises either.
private def answered(&) : String
  yield.inspect
rescue error
  "#{error.class}: #{error.message}"
end

private def series_answers : Array(Tuple(String, Proc(Prism::Series, String)))
  [
    {"to_a", ->(s : Prism::Series) { answered { s.to_a } }},
    {"to_arrow", ->(s : Prism::Series) { answered { Prism::Values.extract(s.to_arrow) } }},
    {"unique", ->(s : Prism::Series) { answered { s.unique.to_a } }},
    {"n_unique", ->(s : Prism::Series) { answered { s.n_unique } }},
    {"sort", ->(s : Prism::Series) { answered { s.sort.to_a } }},
    {"sort desc", ->(s : Prism::Series) { answered { s.sort(order: :desc).to_a } }},
    {"sort nulls first", ->(s : Prism::Series) { answered { s.sort(nulls: :first).to_a } }},
    {"head(4)", ->(s : Prism::Series) { answered { s.head(4).to_a } }},
    {"tail(4)", ->(s : Prism::Series) { answered { s.tail(4).to_a } }},
    {"slice(1,3)", ->(s : Prism::Series) { answered { s.slice(1, 3).to_a } }},
    {"slice(9,2)", ->(s : Prism::Series) { answered { s.slice(9, 2).to_a } }},
    {"[1]", ->(s : Prism::Series) { answered { s[1] } }},
    {"[9]?", ->(s : Prism::Series) { answered { s[9]? } }},
    {"is_null", ->(s : Prism::Series) { answered { s.is_null.to_a } }},
    {"fill_null(0)", ->(s : Prism::Series) { answered { s.fill_null(0).to_a } }},
    {"cast", ->(s : Prism::Series) { answered { s.cast(Arrow::DataType.float64).to_a } }},
    {"count", ->(s : Prism::Series) { answered { s.count } }},
    {"sum", ->(s : Prism::Series) { answered { s.sum } }},
    {"mean", ->(s : Prism::Series) { answered { s.mean } }},
    {"std", ->(s : Prism::Series) { answered { s.std } }},
    {"median", ->(s : Prism::Series) { answered { s.median } }},
  ]
end

# The shape a reader or `from_columns` produces: the field's flag follows the
# data, so a chunk with no nulls declares a non-null column.
private def nullable_frame(values : Array(Int64?)) : Prism::DataFrame
  Prism.from_columns({
    "a" => Arrow::PrimitiveArray(Int64).from_nullable(values).as(Arrow::ArrayBase),
  })
end

describe "chunk boundary matrix" do
  it "sees the same rows from every chunking" do
    chunk_frames.each do |frame|
      frame.row_count.should eq(6)
      frame.schema.should eq(chunk_schema)
    end

    expect_parity("rows") { |df| df.rows }
    expect_parity("row(4)") { |df| df.row(4) }
    expect_parity("each_row") do |df|
      rows = [] of Prism::RowHash
      df.each_row { |row| rows << row }
      rows
    end
  end

  it "answers the same for every row-window verb" do
    expect_parity("head(4)") { |df| df.head(4).rows }
    expect_parity("tail(4)") { |df| df.tail(4).rows }
    expect_parity("slice(1,3)") { |df| df.slice(1, 3).rows }
    expect_parity("slice(2,2)") { |df| df.slice(2, 2).rows }
    expect_parity("slice(9,2)") { |df| df.slice(9, 2).rows }
    expect_parity("[1..3]") { |df| df[1..3].rows }
    expect_parity("[-2..]") { |df| df[-2..].rows }
    expect_parity("[3...3]") { |df| df[3...3].rows }
    expect_parity("[0...0]") { |df| df[0...0].rows }
  end

  it "answers the same for every frame verb" do
    expect_parity("sort_by(a)") { |df| df.sort_by("a").rows }
    expect_parity("sort_by(a,b desc)") { |df| df.sort_by("a", "b", order: :desc).rows }
    expect_parity("sort_by(b nulls first)") { |df| df.sort_by("b", nulls: :first).rows }
    expect_parity("distinct") { |df| df.distinct.rows }
    expect_parity("distinct(a)") { |df| df.distinct("a").rows }
    expect_parity("drop_nulls") { |df| df.drop_nulls.rows }
    expect_parity("drop_nulls(b)") { |df| df.drop_nulls("b").rows }
    expect_parity("filter(a > 1)") { |df| df.filter(col("a") > 1_i64).rows }
    expect_parity("filter(b not null)") { |df| df.filter(col("b").is_not_null).rows }
    expect_parity("group_by(b).count") { |df| df.group_by("b").count.rows }
    expect_parity("group_by(a).aggregate") do |df|
      df.group_by("a").aggregate(
        s: col("c").sum,
        m: col("c").mean,
        mn: col("a").min,
        mx: col("a").max,
        n: col("a").count,
      ).rows
    end
    expect_parity("with_row_index") { |df| df.with_row_index.rows }
    expect_parity("with_column") { |df| df.with_column("d", col("a") + 1_i64).rows }
    expect_parity("top_n(2,c)") { |df| df.top_n(2, "c").rows }
    expect_parity("select(exprs)") { |df| df.select(col("a"), (col("c") * 2).alias("d")).rows }
    expect_parity("hstack") do |df|
      df.select("a", "b").hstack(df.select("c").rename({"c" => "d"})).rows
    end
    expect_parity("join") { |df| df.join(df.select("a", "b"), on: "a").rows }
    expect_parity("concat") { |df| Prism.concat([df, df]).rows }
    expect_parity("fill_null(map)") { |df| df.fill_null({"a" => 0_i64, "b" => "x"}).rows }
    expect_parity("fill_null(forward)") { |df| df.fill_null(strategy: :forward).rows }
    expect_parity("fill_null(backward)") { |df| df.fill_null(strategy: :backward).rows }
    expect_parity("cast(a -> f64)") { |df| df.cast({"a" => Arrow::DataType.float64}).rows }
    expect_parity("to_arrow") do |df|
      df.to_arrow.columns.map { |column| Prism::Values.extract(column) }
    end
    expect_parity("display") { |df| df.to_s }
  end

  it "sees nothing from zero-row chunks between the rows" do
    gapped = gapped_frame
    one_batch = chunk_frames.first

    gapped.row_count.should eq(6)
    gapped.schema.should eq(one_batch.schema)
    gapped.rows.should eq(one_batch.rows)
    gapped.head(4).rows.should eq(one_batch.head(4).rows)
    gapped.tail(4).rows.should eq(one_batch.tail(4).rows)
    gapped.slice(1, 3).rows.should eq(one_batch.slice(1, 3).rows)
    gapped.sort_by("a").rows.should eq(one_batch.sort_by("a").rows)
    gapped.distinct.rows.should eq(one_batch.distinct.rows)
    gapped.with_row_index.rows.should eq(one_batch.with_row_index.rows)
    gapped.group_by("a").count.rows.should eq(one_batch.group_by("a").count.rows)
    gapped["a"].to_a.should eq([3_i64, nil, 1_i64, 2_i64, nil, 1_i64])
    gapped["b"].to_a.should eq(["c", "a", nil, "b", "e", "a"])
  end

  it "answers the same column from every chunking" do
    frames = chunk_frames

    %w[a b c].each do |name|
      series_answers.each do |label, answer|
        expected = answer.call(frames.first[name])

        frames.each do |frame|
          answer.call(frame[name]).should eq(expected), "#{name}.#{label}"
        end
      end
    end
  end

  it "combines two columns whose chunk boundaries differ" do
    frames = chunk_frames
    reference = frames.first

    frames.skip(1).each do |other|
      left = reference["a"]
      right = other["a"]

      (left + right).to_a.should eq([6_i64, nil, 2_i64, 4_i64, nil, 2_i64])
      (reference["c"] * other["c"]).to_a.should eq([2.25, nil, 4.0, 0.0, 10.5625, nil])
      (left == right).to_a.should eq([true, nil, true, true, nil, true])
      (left > right).to_a.should eq([false, nil, false, false, nil, false])
    end
  end

  it "gives a schema-only frame's column an empty array of its dtype" do
    schema = Arrow::Schema.new([Arrow::Field.new("a", Arrow::DataType.int64, true)])
    frame = Prism::DataFrame.new(schema, [] of Arrow::RecordBatch)
    series = frame["a"]

    series.to_a.should eq([] of Prism::Value)
    series.to_arrow.data_type.should eq(Arrow::DataType.int64)
    series.to_arrow.len.should eq(0)
    series.count.should eq(0)
    series.sum.should be_nil
    series.n_unique.should eq(0)
    frame.to_arrow.num_rows.should eq(0)
  end
end

describe "batch nullability" do
  it "unions the flags of the batches a frame is built from" do
    with_null = nullable_frame([1_i64, nil])
    without = nullable_frame([2_i64, 3_i64])

    with_null.schema.fields[0].nullable?.should be_true
    without.schema.fields[0].nullable?.should be_false

    frame = Prism.from_batches([without.to_arrow, with_null.to_arrow, without.to_arrow])
    frame.schema.fields[0].nullable?.should be_true
    frame["a"].to_a.should eq([2_i64, 3_i64, 1_i64, nil, 2_i64, 3_i64])
    frame.batches.each { |batch| batch.schema.should eq(frame.schema) }
  end

  it "unions nullability when concatenating, in either order" do
    with_null = nullable_frame([1_i64, nil])
    without = nullable_frame([2_i64, 3_i64])

    [Prism.concat([with_null, without]), Prism.concat([without, with_null])].each do |stacked|
      stacked.schema.fields[0].nullable?.should be_true
      stacked.row_count.should eq(4)
    end

    # Nothing contributed a null, so the column stays non-null.
    Prism.concat([without, without]).schema.fields[0].nullable?.should be_false
  end

  it "restamps a stricter batch to an explicit nullable schema" do
    schema = Arrow::Schema.new([Arrow::Field.new("a", Arrow::DataType.int64, true)])
    strict = nullable_frame([1_i64, 2_i64])

    frame = Prism.from_batches([strict.to_arrow], schema: schema)
    frame.schema.should eq(schema)
    frame.batches.first.schema.should eq(schema)
    frame["a"].to_a.should eq([1_i64, 2_i64])
  end

  it "refuses a nullable batch under an explicit non-null schema" do
    schema = Arrow::Schema.new([Arrow::Field.new("a", Arrow::DataType.int64, false)])
    loose = nullable_frame([1_i64, nil])

    expect_raises(Prism::SchemaError, /column a: expected non-null, got nullable/) do
      Prism.from_batches([loose.to_arrow], schema: schema)
    end
  end

  it "still refuses a chunk that disagrees on dtype or names" do
    wide = Prism.from_columns({
      "a" => Arrow::PrimitiveArray(Int32).from_values([1_i32]).as(Arrow::ArrayBase),
    })
    narrow = nullable_frame([1_i64, 2_i64])

    expect_raises(Prism::SchemaError, /column a: Int64 vs Int32/) do
      Prism.from_batches([narrow.to_arrow, wide.to_arrow])
    end
    expect_raises(Prism::SchemaError, /column 0: expected "a", got "b"/) do
      Prism.from_batches([narrow.to_arrow, Arrow::RecordBatch.from_columns({
        "b" => Arrow::PrimitiveArray(Int64).from_values([1_i64]).as(Arrow::ArrayBase),
      })])
    end
  end
end
