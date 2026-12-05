require "../spec_helper"

include Prism::DSL

private def series_of(values : Array(Int64?), name = "v")
  Prism::Series.new(name, [Arrow::Int64Array.from_nullable(values)] of Arrow::ArrayBase, Arrow::DataType.int64)
end

private def int32_series(values : Array(Int32), name = "v")
  Prism::Series.new(
    name,
    [Arrow::PrimitiveArray(Int32).from_values(values)] of Arrow::ArrayBase,
    Arrow::DataType.int32,
  )
end

private def float_series(values : Array(Float64), name = "v")
  Prism::Series.new(name, [Arrow::Float64Array.from_values(values)] of Arrow::ArrayBase, Arrow::DataType.float64)
end

private def string_series(values : Array(String?), dtype : Arrow::DataType = Arrow::DataType.utf8, name = "v")
  array = if dtype.kind.large_utf8?
            Arrow::LargeStringArray.from_nullable(values)
          else
            Arrow::StringArray.from_nullable(values)
          end
  Prism::Series.new(name, [array.as(Arrow::ArrayBase)], dtype)
end

private def decimal_series(values : Array(Int128), scale : Int32, name = "v")
  Prism::Series.new(
    name,
    [Arrow::PrimitiveArray(Int128).from_values(values)
      .with_data_type(Arrow::DataType.decimal128(10, scale)).as(Arrow::ArrayBase)],
    Arrow::DataType.decimal128(10, scale),
  )
end

private def list_series(name = "v")
  Prism::Series.new(
    name,
    [Arrow::ListArray.from_iter_primitive(Int64, [[1_i64], [2_i64]]).as(Arrow::ArrayBase)],
    Arrow::DataType.list(Arrow::Field.new("item", Arrow::DataType.int64, true)),
  )
end

describe "Series comparison matrix" do
  it "unifies the dtype of two series, like the expression it mirrors" do
    narrow = int32_series([1_i32, 2_i32])
    wide = series_of([1_i64, 3_i64], name: "w")

    (narrow == wide).to_a.should eq([true, false])
    (narrow != wide).to_a.should eq([false, true])
    (narrow < wide).to_a.should eq([false, true])

    frame = Prism.from_columns({
      "a" => narrow.to_arrow,
      "b" => wide.to_arrow,
    })
    expected = frame.select((col("a") == col("b")).alias("r"))["r"].to_a
    (frame["a"] == frame["b"]).to_a.should eq(expected)
  end

  it "unifies floats, string layouts and decimals at different scales" do
    ints = series_of([1_i64, 3_i64])
    floats = float_series([1.0, 3.0], name: "w")
    (ints == floats).to_a.should eq([true, true])
    (ints > floats).to_a.should eq([false, false])

    short = string_series(["a", "b"])
    long = string_series(["a", "c"], dtype: Arrow::DataType.large_utf8, name: "w")
    (short == long).to_a.should eq([true, false])

    hundredths = decimal_series([100_i128, 200_i128], 2)                 # 1.00, 2.00
    thousandths = decimal_series([1_000_i128, 3_000_i128], 3, name: "w") # 1.000, 3.000
    (hundredths == thousandths).to_a.should eq([true, false])
    (hundredths < thousandths).to_a.should eq([false, true])
  end

  it "keeps nulls as null and refuses a pair with no common dtype, naming it" do
    holes = series_of([1_i64, nil, 3_i64])
    whole = series_of([1_i64, 2_i64, 4_i64], name: "w")

    (holes == whole).to_a.should eq([true, nil, false])
    (holes < whole).to_a.should eq([false, nil, true])

    expect_raises(Prism::DtypeError, /"v".*Int64.*Utf8|"v".*Utf8.*Int64/) do
      holes == string_series(["a", "b", "c"], name: "w")
    end
  end

  it "names the column when a literal has no common dtype" do
    series = string_series(["a", "b"])

    # The literal path goes through `Coerce.with_literal`, which cannot see the
    # column, so `Series#compare` adds the name (the same rule the pair path
    # follows).
    expect_raises(Prism::DtypeError, /"v".*Utf8.*Int64|"v".*Int64.*Utf8/) do
      series > 1_i64
    end
  end

  it "compares floats by Arrow's total order and says so" do
    # The comparison kernels are arrow-rs': IEEE total order. So NaN equals NaN
    # and -0.0 does not equal 0.0 — the opposite of IEEE `==` and of Polars, and
    # why membership (canonical keys) is documented separately.
    nans = float_series([Float64::NAN, 1.0])
    zeros = float_series([-0.0, 0.0], name: "w")

    (nans == nans).to_a.should eq([true, true])
    (zeros == zeros).to_a.should eq([true, true])
    (zeros < float_series([0.0, 0.0], name: "w")).to_a.should eq([true, false])
  end

  it "folds an integer literal the column cannot hold, instead of nulling it" do
    # The expression path answers a constant for an out-of-range literal; the
    # series surface used to null every row because the literal was cast into the
    # column's dtype.
    values = int32_series([1_i32, 2_i32])
    big = 9_000_000_000_i64

    (values > big).to_a.should eq([false, false])
    (values < big).to_a.should eq([true, true])
    (values >= big).to_a.should eq([false, false])
    (values == big).to_a.should eq([false, false])
    (values != big).to_a.should eq([true, true])

    # The null slots stay null, like any comparison.
    assert_nullable = Prism.from_columns({
      "a" => Arrow::PrimitiveArray(Int32).from_nullable([1_i32, nil]).as(Arrow::ArrayBase),
    })["a"]
    (assert_nullable > big).to_a.should eq([false, nil])

    # A negative literal below the range folds the other way.
    (values > -9_000_000_000_i64).to_a.should eq([true, true])

    # And the expression path agrees.
    frame = Prism.from_columns({"a" => values.to_arrow})
    frame.select((col("a") > lit(big)).alias("r"))["r"].to_a.should eq([false, false])
    frame.select((col("a") < lit(big)).alias("r"))["r"].to_a.should eq([true, true])
  end

  it "refuses a nested comparison, naming the series" do
    lists = list_series

    expect_raises(Prism::DtypeError, /"v".*List\(Int64\)/) { lists == lists }
    expect_raises(Prism::DtypeError, /column "v".*List\(Int64\)/) do
      Prism.from_columns({"v" => lists.to_arrow}).select((col("v") == col("v")).alias("r"))
    end
  end

  it "compares series whose chunk boundaries differ" do
    left = Prism::Series.new("v", [
      Arrow::Int64Array.from_values([1_i64]),
      Arrow::Int64Array.from_values([2_i64, 3_i64]),
    ] of Arrow::ArrayBase, Arrow::DataType.int64)
    right = series_of([1_i64, 2_i64, 3_i64], name: "w")

    (left == right).to_a.should eq([true, true, true])
  end

  it "requires equal lengths, naming the series" do
    expect_raises(ArgumentError, /"v".*3 rows.*1/) do
      series_of([1_i64, 2_i64, 3_i64]) == series_of([1_i64], name: "w")
    end
  end
end
