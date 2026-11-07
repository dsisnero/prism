require "../spec_helper"

include Prism::DSL

# One frame with a null in every column, split into two batches: the three
# `fill_null` forms (value, per-column hash, `strategy:`) are compared on the
# same data.
private def fill_frame : Prism::DataFrame
  Prism.from_columns({
    "i" => Arrow::Int64Array.from_nullable([1_i64, nil, 3_i64, nil]),
    "f" => Arrow::Float64Array.from_nullable([1.5, nil, 3.5, nil]),
    "s" => Arrow::StringArray.from_nullable(["a", nil, "c", nil]),
    "b" => Arrow::BooleanArray.from_nullable([true, nil, false, nil]),
    "d" => Arrow::PrimitiveArray(Int128).from_nullable([123_i128, nil, 456_i128, nil])
      .with_data_type(Arrow::DataType.decimal128(10, 2)).as(Arrow::ArrayBase),
    "dict" => Arrow::DictionaryArray(Int32).from_options(["x", nil, "y", nil]).as(Arrow::ArrayBase),
  })
end

private def chunked_fill_frame : Prism::DataFrame
  frame = fill_frame
  batch = frame.to_arrow
  Prism::DataFrame.new(frame.schema, [batch.slice(0, 2), batch.slice(2, 2)])
end

# Without the dictionary column: the strategy kernels cover the rest, and the
# refusal of a dictionary is a case of its own.
private def strategy_frame : Prism::DataFrame
  frame = fill_frame
  frame.select("i", "f", "s", "b", "d")
end

private def chunked_strategy_frame : Prism::DataFrame
  frame = strategy_frame
  batch = frame.to_arrow
  Prism::DataFrame.new(frame.schema, [batch.slice(0, 2), batch.slice(2, 2)])
end

private def flags(frame : Prism::DataFrame) : Array(String)
  frame.schema.fields.map { |field| "#{field.name}:#{field.nullable? ? "null" : "nn"}" }
end

describe "fill_null matrix" do
  it "fills only the columns the value's family fits" do
    filled = fill_frame.fill_null(0_i64)

    flags(filled).should eq([
      "i:nn", "f:nn", "s:null", "b:null", "d:nn", "dict:null",
    ])
    filled["i"].to_a.should eq([1_i64, 0_i64, 3_i64, 0_i64])
    filled["f"].to_a.should eq([1.5, 0.0, 3.5, 0.0])
    filled["d"].to_a.should eq([1.23, 0.0, 4.56, 0.0].map { |v| BigDecimal.new(v.to_s) })
    # A string, a boolean and a dictionary column are left exactly as they were.
    filled["s"].to_a.should eq(["a", nil, "c", nil])
    filled["b"].to_a.should eq([true, nil, false, nil])
    filled["dict"].to_a.should eq(["x", nil, "y", nil])
  end

  it "fills a float column with a float, leaving integers and decimals alone" do
    filled = fill_frame.fill_null(0.5)

    flags(filled).should eq([
      "i:null", "f:nn", "s:null", "b:null", "d:null", "dict:null",
    ])
    filled["i"].to_a.should eq([1_i64, nil, 3_i64, nil])
    filled["f"].to_a.should eq([1.5, 0.5, 3.5, 0.5])
  end

  it "fills the named columns, and raises for one the value cannot fit" do
    frame = fill_frame

    named = frame.fill_null({"i" => 0_i64, "s" => "x"})
    flags(named).should eq([
      "i:nn", "f:null", "s:nn", "b:null", "d:null", "dict:null",
    ])
    named["i"].to_a.should eq([1_i64, 0_i64, 3_i64, 0_i64])
    named["s"].to_a.should eq(["a", "x", "c", "x"])

    expect_raises(Prism::DtypeError, /column "i" \(Int64\) with Float64/) do
      frame.fill_null({"i" => 0.5})
    end
    expect_raises(Prism::ColumnNotFound, /"nope"/) { frame.fill_null({"nope" => 0_i64}) }
  end

  it "carries a strategy across chunk boundaries" do
    frame = chunked_strategy_frame

    forward = frame.fill_null(strategy: :forward)
    forward["i"].to_a.should eq([1_i64, 1_i64, 3_i64, 3_i64])
    forward["s"].to_a.should eq(["a", "a", "c", "c"])

    backward = frame.fill_null(strategy: :backward)
    backward["i"].to_a.should eq([1_i64, 3_i64, 3_i64, nil])
    # Every column keeps its flag: the edges of the column survive.
    flags(backward).should eq(flags(frame))
  end

  it "answers the same rows chunked and whole for the value form" do
    whole = fill_frame.fill_null(0_i64)
    chunked = chunked_fill_frame.fill_null(0_i64)

    chunked.schema.should eq(whole.schema)
    chunked.to_arrow.should eq(whole.to_arrow)
  end

  it "refuses a strategy the kernel does not implement, naming the column" do
    expect_raises(Prism::DtypeError, /"dict"/) do
      fill_frame.fill_null(strategy: :forward)
    end
    expect_raises(Prism::DtypeError, /"dict"/) do
      chunked_fill_frame.fill_null(strategy: :backward)
    end
  end

  it "leaves the operand's nullability when the replacement is null" do
    # Filling nulls with null changes nothing, so it must not widen the schema:
    # a non-null column stays non-null, and a nullable one keeps its flag.
    solid = Prism.from_columns({"v" => Arrow::Int64Array.from_values([1_i64, 2_i64])})
    holes = Prism.from_columns({"v" => Arrow::Int64Array.from_nullable([1_i64, nil])})

    solid.fill_null(nil).schema.field_with_name("v").nullable?.should be_false
    solid.fill_null(nil).rows.should eq([{"v" => 1_i64}, {"v" => 2_i64}])
    holes.fill_null(nil).schema.field_with_name("v").nullable?.should be_true
    holes.fill_null(nil)["v"].to_a.should eq([1_i64, nil])

    # The expression follows the same rule.
    col("v").fill_null(nil).nullable?(solid.schema).should be_false
    col("v").fill_null(nil).nullable?(holes.schema).should be_true
    # A non-null replacement still drops the flag where the operand had holes.
    col("v").fill_null(0_i64).nullable?(holes.schema).should be_false
  end

  it "handles zero rows and zero batches" do
    frame = fill_frame
    empty_rows = frame.head(0)
    no_batches = Prism::DataFrame.new(frame.schema, [] of Arrow::RecordBatch)

    empty_rows.fill_null(0_i64).row_count.should eq(0)
    empty_rows.fill_null(strategy: :forward).row_count.should eq(0)
    no_batches.fill_null(0_i64).row_count.should eq(0)
    no_batches.fill_null(strategy: :backward).row_count.should eq(0)
  end

  it "is on Series, both forms" do
    series = chunked_fill_frame["i"]

    series.fill_null(0_i64).to_a.should eq([1_i64, 0_i64, 3_i64, 0_i64])
    series.fill_null(strategy: :forward).to_a.should eq([1_i64, 1_i64, 3_i64, 3_i64])
    expect_raises(Prism::DtypeError, /"i"/) { series.fill_null("x") }
  end
end
