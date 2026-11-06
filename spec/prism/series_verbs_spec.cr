require "../spec_helper"

include Prism::DSL

private def series(values : Array(Int64?), name = "v", dtype = Arrow::DataType.int64)
  Prism::Series.new(name, [Arrow::Int64Array.from_nullable(values)] of Arrow::ArrayBase, dtype)
end

private def chunked(values : Array(Array(Int64)), name = "v")
  chunks = values.map { |part| Arrow::Int64Array.from_values(part).as(Arrow::ArrayBase) }
  Prism::Series.new(name, chunks, Arrow::DataType.int64)
end

private def chunked_nullable(values : Array(Array(Int64?)), name = "v")
  chunks = values.map { |part| Arrow::Int64Array.from_nullable(part).as(Arrow::ArrayBase) }
  Prism::Series.new(name, chunks, Arrow::DataType.int64)
end

private def empty_series(name = "v")
  Prism::Series.new(name, [] of Arrow::ArrayBase, Arrow::DataType.int64)
end

describe Prism::Series do
  describe "statistical aggregates" do
    it "computes the sample variance and standard deviation, skipping nulls" do
      values = series([1_i64, 2_i64, nil, 3_i64, 4_i64])

      # mean 2.5, squared deviations 2.25 + 0.25 + 0.25 + 2.25 = 5, / (4 - 1)
      values.variance.not_nil!.should be_close(5.0 / 3.0, 1e-12)
      values.std.not_nil!.should be_close(Math.sqrt(5.0 / 3.0), 1e-12)
    end

    it "takes ddof like Polars (1 by default, 0 for the population)" do
      values = series([1_i64, 2_i64, 3_i64])

      values.variance(ddof: 0).not_nil!.should be_close(2.0 / 3.0, 1e-12)
      values.std(ddof: 0).not_nil!.should be_close(Math.sqrt(2.0 / 3.0), 1e-12)
    end

    it "answers nil when there are too few values" do
      series([1_i64]).variance.should be_nil
      series([1_i64]).std.should be_nil
      series([1_i64]).variance(ddof: 0).should eq(0.0)
      series([1_i64, nil]).std.should be_nil
      series([nil, nil]).variance.should be_nil
      empty_series.variance.should be_nil
      empty_series.std.should be_nil
    end

    it "merges chunks instead of consolidating them" do
      parts = chunked([[1_i64, 2_i64], [3_i64, 4_i64], [5_i64]])
      whole = series([1_i64, 2_i64, 3_i64, 4_i64, 5_i64])

      parts.variance.not_nil!.should be_close(whole.variance.not_nil!, 1e-12)
      parts.std.not_nil!.should be_close(whole.std.not_nil!, 1e-12)
    end

    it "widens boolean and Float16 columns like the expression does" do
      flag = Prism::Series.new(
        "f",
        [Arrow::BooleanArray.from_nullable([true, false, true])] of Arrow::ArrayBase,
        Arrow::DataType.boolean
      )
      # p = 2/3, population variance p(1 - p) = 2/9
      flag.variance(ddof: 0).not_nil!.should be_close(2.0 / 9.0, 1e-12)
    end

    it "computes the median, averaging the middle pair when even" do
      series([3_i64, 1_i64, nil, 2_i64]).median.should eq(2.0)
      series([4_i64, 1_i64, 2_i64]).median.should eq(2.0)
      series([4_i64, 1_i64, 2_i64, 3_i64]).median.should eq(2.5)
      floats = Prism::Series.new(
        "v",
        [Arrow::Float64Array.from_values([2.5])] of Arrow::ArrayBase,
        Arrow::DataType.float64
      )
      floats.median.should eq(2.5)
      empty_series.median.should be_nil
    end

    it "takes the median of a chunked column" do
      chunked_nullable([[5_i64, 1_i64], [nil, 3_i64], [2_i64]]).median.should eq(2.5)
    end

    it "matches the expression aggregate over the same values" do
      frame = Prism.from_columns({
        "k" => Arrow::StringArray.from_values(["only", "only", "only", "only"]),
        "v" => Arrow::Int64Array.from_nullable([1_i64, 2_i64, nil, 4_i64]),
      })

      aggregated = frame.group_by("k").aggregate(
        v_std: col("v").std,
        v_variance: col("v").variance,
        v_median: col("v").median,
      )

      aggregated["v_std"].to_a.first.as(Float64).should be_close(frame["v"].std.not_nil!, 1e-12)
      aggregated["v_variance"].to_a.first.as(Float64).should be_close(frame["v"].variance.not_nil!, 1e-12)
      aggregated["v_median"].to_a.first.as(Float64).should eq(frame["v"].median)
    end

    it "refuses a non-numeric column, naming it" do
      text = Prism::Series.new(
        "s",
        [Arrow::StringArray.from_values(["a", "b"])] of Arrow::ArrayBase,
        Arrow::DataType.utf8
      )

      expect_raises(Prism::DtypeError, /"s": variance/) { text.variance }
      expect_raises(Prism::DtypeError, /"s": std/) { text.std }
      expect_raises(Prism::DtypeError, /"s": median/) { text.median }
    end
  end

  describe "arithmetic" do
    it "combines two series element-wise, propagating nulls" do
      left = series([1_i64, nil, 3_i64])
      right = series([10_i64, 20_i64, 30_i64], name: "w")

      sum = left + right
      sum.name.should eq("v")
      sum.dtype.should eq(Arrow::DataType.int64)
      sum.to_a.should eq([11_i64, nil, 33_i64])

      (left - right).to_a.should eq([-9_i64, nil, -27_i64])
      (left * right).to_a.should eq([10_i64, nil, 90_i64])
      (right / left).to_a.should eq([10_i64, nil, 10_i64])
      (right % left).to_a.should eq([0_i64, nil, 0_i64])
    end

    it "coerces a literal the way the expression does" do
      values = series([1_i64, nil, 3_i64])

      (values + 1).to_a.should eq([2_i64, nil, 4_i64])
      (values + 1.5).dtype.should eq(Arrow::DataType.float64)
      (values + 1.5).to_a.should eq([2.5, nil, 4.5])
      (values / 2).to_a.should eq([0_i64, nil, 1_i64])
    end

    it "widens two series of different widths" do
      narrow = Prism::Series.new(
        "n",
        [Arrow::Int32Array.from_values([1_i32, 2_i32])] of Arrow::ArrayBase,
        Arrow::DataType.int32
      )
      wide = series([10_i64, 20_i64], name: "w")

      sum = narrow + wide
      sum.dtype.should eq(Arrow::DataType.int64)
      sum.to_a.should eq([11_i64, 22_i64])
    end

    it "keeps a decimal's scale and uses the kernel's result dtype" do
      frame = Prism.from_columns({
        "d" => Arrow::PrimitiveArray(Int128).from_values([123_i128, -456_i128])
          .with_data_type(Arrow::DataType.decimal128(10, 2)).as(Arrow::ArrayBase),
      })

      added = frame["d"] + 1
      expected = frame.with_column("r", col("d") + lit(1))["r"]

      added.dtype.should eq(expected.dtype)
      added.dtype.scale.should eq(2)
      added.to_a.should eq(expected.to_a)
    end

    it "combines series whose chunk boundaries differ" do
      left = chunked([[1_i64, 2_i64], [3_i64, 4_i64]])
      right = chunked([[10_i64], [20_i64, 30_i64, 40_i64]], name: "w")

      (left + right).to_a.should eq([11_i64, 22_i64, 33_i64, 44_i64])
      (left + right).chunks.size.should eq(1)
    end

    it "keeps a series with no chunks empty" do
      sum = empty_series + 1

      sum.size.should eq(0)
      sum.to_a.should be_empty
      sum.dtype.should eq(Arrow::DataType.int64)

      one_empty = Prism::Series.new(
        "v",
        [Arrow::Int64Array.from_values([] of Int64)] of Arrow::ArrayBase,
        Arrow::DataType.int64
      )
      (empty_series + one_empty).size.should eq(0)
      (empty_series + one_empty).dtype.should eq(Arrow::DataType.int64)
    end

    it "negates numeric and duration columns, and refuses the rest" do
      series([1_i64, nil, -3_i64]).-.to_a.should eq([-1_i64, nil, 3_i64])

      duration = Prism::Series.new(
        "d",
        [Arrow::PrimitiveArray(Int64).from_values([1_i64, 2_i64])
          .with_data_type(Arrow::DataType.duration(Arrow::TimeUnit::Microsecond))
          .as(Arrow::ArrayBase)] of Arrow::ArrayBase,
        Arrow::DataType.duration(Arrow::TimeUnit::Microsecond)
      )
      (-duration).to_a.should eq([-1.microsecond, -2.microseconds])

      text = Prism::Series.new(
        "s",
        [Arrow::StringArray.from_values(["a"])] of Arrow::ArrayBase,
        Arrow::DataType.utf8
      )
      expect_raises(Prism::DtypeError, /"s": cannot negate/) { -text }
    end

    it "raises a Prism error for a pair with no arithmetic meaning" do
      text = Prism::Series.new(
        "s",
        [Arrow::StringArray.from_values(["a", "b"])] of Arrow::ArrayBase,
        Arrow::DataType.utf8
      )

      expect_raises(Prism::DtypeError, /"s": cannot add Utf8 and Utf8/) { text + text }
      expect_raises(Prism::DtypeError, /"v": cannot combine Int64 and Utf8/) { series([1_i64]) + "x" }
    end

    it "requires equal lengths and lets the kernel's own errors through" do
      expect_raises(ArgumentError, /cannot add 3 rows/) { series([1_i64, 2_i64, 3_i64]) + series([1_i64]) }
      expect_raises(Arrow::ArrowError, /Divide by zero/) { series([1_i64]) / 0 }
    end
  end

  describe "arithmetic matches the expressions it mirrors" do
    it "gives the same dtype and values as the column expression" do
      frame = Prism.from_columns({
        "i32" => Arrow::Int32Array.from_values([1_i32, 2_i32, 3_i32]),
        "i64" => Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64]),
        "f64" => Arrow::Float64Array.from_values([1.5, 2.5, 3.5]),
        "d"   => Arrow::PrimitiveArray(Int128).from_values([123_i128, -456_i128, 0_i128])
          .with_data_type(Arrow::DataType.decimal128(10, 2)).as(Arrow::ArrayBase),
        "ts" => Arrow::PrimitiveArray(Int64).from_values([1_000_000_i64, 2_000_000_i64, 3_000_000_i64])
          .with_data_type(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)).as(Arrow::ArrayBase),
        "dur" => Arrow::PrimitiveArray(Int64).from_values([1_000_000_i64, 2_000_000_i64, 3_000_000_i64])
          .with_data_type(Arrow::DataType.duration(Arrow::TimeUnit::Microsecond)).as(Arrow::ArrayBase),
      })

      cases = [
        {"i32 + i64", col("i32") + col("i64"), ->(f : Prism::DataFrame) { f["i32"] + f["i64"] }},
        {"i64 * 2", col("i64") * lit(2), ->(f : Prism::DataFrame) { f["i64"] * 2 }},
        {"f64 + i64", col("f64") + col("i64"), ->(f : Prism::DataFrame) { f["f64"] + f["i64"] }},
        {"d + 1", col("d") + lit(1), ->(f : Prism::DataFrame) { f["d"] + 1 }},
        {"d * i64", col("d") * col("i64"), ->(f : Prism::DataFrame) { f["d"] * f["i64"] }},
        {"ts - ts", col("ts") - col("ts"), ->(f : Prism::DataFrame) { f["ts"] - f["ts"] }},
        {"ts + dur", col("ts") + col("dur"), ->(f : Prism::DataFrame) { f["ts"] + f["dur"] }},
      ]

      cases.each do |(label, expr, series_op)|
        expected = frame.with_column("r", expr)["r"]
        actual = series_op.call(frame)

        actual.dtype.should eq(expected.dtype), label
        actual.to_a.should eq(expected.to_a), label
      end
    end
  end

  describe "#sort" do
    it "sorts ascending with nulls last, like a one-column frame" do
      values = series([3_i64, nil, 1_i64, 2_i64])

      sorted = values.sort
      sorted.to_a.should eq([1_i64, 2_i64, 3_i64, nil])
      sorted.dtype.should eq(Arrow::DataType.int64)
      sorted.name.should eq("v")
    end

    it "takes order and null placement like sort_by" do
      values = series([3_i64, nil, 1_i64])

      values.sort(order: :desc).to_a.should eq([3_i64, 1_i64, nil])
      values.sort(nulls: :first).to_a.should eq([nil, 1_i64, 3_i64])
      values.sort(order: :desc, nulls: :first).to_a.should eq([nil, 3_i64, 1_i64])
    end

    it "collapses a chunked series and agrees with DataFrame#sort_by" do
      frame = Prism.from_columns({
        "v" => Arrow::Int64Array.from_nullable([3_i64, nil, 1_i64, 2_i64]),
      })
      one = frame.to_arrow
      deframed = Prism::DataFrame.new(frame.schema, [one.slice(0, 2), one.slice(2, 2)])

      sorted = deframed["v"].sort
      sorted.chunks.size.should eq(1)
      sorted.to_a.should eq(frame.sort_by("v")["v"].to_a)
      deframed["v"].sort(nulls: :first).to_a.should eq([nil, 1_i64, 2_i64, 3_i64])
      deframed["v"].sort(nulls: :first).to_a.should eq(frame.sort_by("v", nulls: :first)["v"].to_a)
    end

    it "returns an empty series unchanged" do
      empty_series.sort.size.should eq(0)
    end
  end

  describe "#slice, #head and #tail" do
    it "slices across chunk boundaries as views of the chunks" do
      values = chunked([[1_i64, 2_i64], [3_i64, 4_i64]])

      middle = values.slice(1, 2)
      middle.to_a.should eq([2_i64, 3_i64])
      middle.chunks.size.should eq(2)
      middle.chunks.map(&.len).should eq([1, 1])
    end

    it "takes the first and last rows" do
      values = chunked([[1_i64, 2_i64], [3_i64, 4_i64]])

      values.head(3).to_a.should eq([1_i64, 2_i64, 3_i64])
      values.head(3).chunks.map(&.len).should eq([2, 1])
      values.tail(3).to_a.should eq([2_i64, 3_i64, 4_i64])
      values.tail(3).chunks.map(&.len).should eq([1, 2])
    end

    it "returns self when the window covers the column" do
      values = chunked([[1_i64, 2_i64], [3_i64]])
      values.head(9).same_as?(values).should be_true
      values.tail(9).same_as?(values).should be_true
    end

    it "returns an empty series for an empty or past-the-end window" do
      values = chunked([[1_i64, 2_i64]])

      values.head(0).size.should eq(0)
      values.slice(5, 2).size.should eq(0)
      values.slice(0, 0).size.should eq(0)
    end

    it "rejects a negative offset, length or count" do
      values = chunked([[1_i64]])

      expect_raises(ArgumentError) { values.slice(-1, 1) }
      expect_raises(ArgumentError) { values.slice(0, -1) }
      expect_raises(ArgumentError) { values.head(-1) }
      expect_raises(ArgumentError) { values.tail(-1) }
    end
  end

  describe "edge shapes" do
    it "counts no distinct values in a series with no chunks" do
      empty_series.n_unique.should eq(0)
    end

    it "compares series whose chunk boundaries differ" do
      left = chunked([[1_i64, 2_i64], [3_i64, 4_i64]])
      right = chunked([[1_i64], [2_i64, 9_i64, 4_i64]], name: "w")

      (left == right).to_a.should eq([true, true, false, true])
    end

    it "compares two empty series of different chunk shapes" do
      no_chunks = empty_series
      one_empty = Prism::Series.new(
        "v",
        [Arrow::Int64Array.from_values([] of Int64)] of Arrow::ArrayBase,
        Arrow::DataType.int64
      )

      (no_chunks == one_empty).to_a.should be_empty
    end
  end
end
