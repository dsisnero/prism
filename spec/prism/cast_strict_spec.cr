require "../spec_helper"

include Prism::DSL

# One value the target cannot represent, so the two cast modes can be compared on
# the same column: `strict` raises, `strict: false` nulls it (Polars' `strict=False`).
private def dirty_frame : Prism::DataFrame
  Prism.from_columns({
    nn:    Arrow::PrimitiveArray(Int64).from_values([1_i64, 300_i64, 3_i64]).as(Arrow::ArrayBase),
    dirty: Arrow::StringArray.from_nullable(["1", "abc", nil]).as(Arrow::ArrayBase),
  })
end

describe "cast(strict: false)" do
  it "nulls a value that does not fit instead of raising" do
    casted = dirty_frame.cast({"dirty" => Arrow::DataType.int64}, strict: false)

    casted["dirty"].to_a.should eq([1_i64, nil, nil])
  end

  it "is still the default that raises" do
    expect_raises(Prism::DtypeError, /cannot cast column "dirty"/) do
      dirty_frame.cast({"dirty" => Arrow::DataType.int64})
    end
  end

  it "nulls a narrowing overflow" do
    casted = dirty_frame.cast({"nn" => Arrow::DataType.int8}, strict: false)

    casted["nn"].to_a.should eq([1_i8, nil, 3_i8])
  end

  it "declares the column nullable, because it can now invent nulls" do
    casted = dirty_frame.cast({"nn" => Arrow::DataType.int8}, strict: false)

    casted.schema.field_with_name("nn").nullable?.should be_true
    casted["nn"].null_count.should eq(1)
  end

  it "declares nullable even when every value fits" do
    # The claim is about what the cast *can* produce, not what this chunk happens
    # to contain.
    casted = dirty_frame.cast({"nn" => Arrow::DataType.float64}, strict: false)

    casted.schema.field_with_name("nn").nullable?.should be_true
    casted["nn"].null_count.should eq(0)
  end

  it "works frame-wide on a mixed frame" do
    casted = dirty_frame.cast(Arrow::DataType.float64, strict: false)

    casted.dtypes.values.uniq.should eq([Arrow::DataType.float64])
    casted["dirty"].to_a.should eq([1.0, nil, nil])
  end

  it "is on the expression and the plan too" do
    expr = col("dirty").cast(Arrow::DataType.int64, strict: false)
    expr.nullable?(dirty_frame.schema).should be_true

    eager = dirty_frame.with_column("n", expr)
    lazy = dirty_frame.lazy.with_column("n", expr).collect

    eager["n"].to_a.should eq([1_i64, nil, nil])
    lazy.schema.should eq(eager.schema)
    lazy.should eq(eager)
  end

  it "is on Series" do
    dirty_frame["dirty"].cast(Arrow::DataType.int64, strict: false)
      .to_a.should eq([1_i64, nil, nil])
  end

  it "is on the lazy verb, both forms" do
    named = dirty_frame.lazy.cast({"dirty" => Arrow::DataType.int64}, strict: false).collect
    named["dirty"].to_a.should eq([1_i64, nil, nil])

    everything = dirty_frame.lazy.cast(Arrow::DataType.float64, strict: false).collect
    everything.dtypes.values.uniq.should eq([Arrow::DataType.float64])
  end

  it "keeps a strict cast's field non-null, so the two modes differ in schema" do
    strict = dirty_frame.cast({"nn" => Arrow::DataType.float64})
    loose = dirty_frame.cast({"nn" => Arrow::DataType.float64}, strict: false)

    strict.schema.field_with_name("nn").nullable?.should be_false
    loose.schema.field_with_name("nn").nullable?.should be_true
  end

  it "is a different expression from the strict one, so CSE cannot merge them" do
    strict = col("dirty").cast(Arrow::DataType.int64)
    loose = col("dirty").cast(Arrow::DataType.int64, strict: false)

    strict.same_as?(loose).should be_false
    strict.key.should_not eq(loose.key)
  end
end

# `cast(overflowing: true)` is Polars' `wrap_numerical`: a numeric value that
# does not fit wraps (or saturates, for floats) instead of raising or nulling,
# and every other cast still follows `strict`.
private def overflow_frame : Prism::DataFrame
  Prism.from_columns({
    big:  Arrow::PrimitiveArray(Int64).from_values([300_i64, -1_i64, 127_i64]).as(Arrow::ArrayBase),
    neg:  Arrow::PrimitiveArray(Int64).from_values([-1_i64, 0_i64, 1_i64]).as(Arrow::ArrayBase),
    wide: Arrow::Float64Array.from_values([300.0, Float64::NAN, 1.5]).as(Arrow::ArrayBase),
    txt:  Arrow::StringArray.from_nullable(["1", "abc", nil]).as(Arrow::ArrayBase),
  })
end

describe "cast(overflowing: true)" do
  it "wraps an integer overflow instead of raising" do
    casted = overflow_frame.cast({"big" => Arrow::DataType.int8}, overflowing: true)

    casted["big"].to_a.should eq([44_i8, -1_i8, 127_i8])
    casted.dtypes["big"].should eq(Arrow::DataType.int8)
  end

  it "wraps across signedness, so -1 becomes the unsigned maximum" do
    casted = overflow_frame.cast({"neg" => Arrow::DataType.uint64}, overflowing: true)

    casted["neg"].to_a.should eq([UInt64::MAX, 0_u64, 1_u64])
  end

  it "keeps a float overflow when the target is float" do
    casted = overflow_frame.cast({"wide" => Arrow::DataType.float32}, overflowing: true)

    values = casted["wide"].to_a
    values[0].as(Float32).should eq(300.0_f32)
    values[1].as(Float32).nan?.should be_true
  end

  it "saturates and truncates a float target, and maps NaN to zero" do
    casted = overflow_frame.cast({"wide" => Arrow::DataType.uint8}, overflowing: true)

    casted["wide"].to_a.should eq([255_u8, 0_u8, 1_u8])
  end

  it "does not invent nulls, so the field keeps the operand's flag" do
    casted = overflow_frame.cast({"big" => Arrow::DataType.int8}, overflowing: true)

    casted.schema.field_with_name("big").nullable?.should be_false
    casted["big"].null_count.should eq(0)
  end

  it "leaves a non-numeric cast to the strict rule" do
    # `overflowing` only covers numeric overflow; a string that cannot parse is
    # still a cast failure, so strict (the default) raises and `strict: false`
    # nulls.
    expect_raises(Prism::DtypeError, /cannot cast column "txt"/) do
      overflow_frame.cast({"txt" => Arrow::DataType.int64}, overflowing: true)
    end

    nulled = overflow_frame.cast(
      {"txt" => Arrow::DataType.int64}, overflowing: true, strict: false
    )
    nulled["txt"].to_a.should eq([1_i64, nil, nil])
  end

  it "is on the expression, and the plan agrees with the eager verb" do
    expr = col("big").cast(Arrow::DataType.int8, overflowing: true)
    expr.nullable?(overflow_frame.schema).should be_false

    eager = overflow_frame.with_column("small", expr)
    lazy = overflow_frame.lazy.with_column("small", expr).collect

    eager["small"].to_a.should eq([44_i8, -1_i8, 127_i8])
    lazy.schema.should eq(eager.schema)
    lazy.should eq(eager)
  end

  it "is on Series" do
    overflow_frame["big"].cast(Arrow::DataType.int8, overflowing: true)
      .to_a.should eq([44_i8, -1_i8, 127_i8])
  end

  it "is on the lazy verb, both forms" do
    named = overflow_frame.lazy.cast(
      {"big" => Arrow::DataType.int8}, overflowing: true
    ).collect
    named["big"].to_a.should eq([44_i8, -1_i8, 127_i8])

    # Every column must be a numeric pair, so the text column is projected out
    # before the frame-wide cast.
    everything = overflow_frame.select("big", "neg", "wide").lazy.cast(
      Arrow::DataType.float64, overflowing: true
    ).collect
    everything.dtypes.values.uniq.should eq([Arrow::DataType.float64])
  end

  it "stays non-null under strict: false, because wrapping never nulls" do
    # A numeric wrap has no failure mode, so the non-strict nulling rule does not
    # apply to it; the operand's flag is the honest answer for a numeric pair.
    wrapping = col("big").cast(Arrow::DataType.int8, strict: false, overflowing: true)
    wrapping.nullable?(overflow_frame.schema).should be_false

    # A pair without a wrapping rule still follows `strict: false`.
    text = col("txt").cast(Arrow::DataType.int64, strict: false, overflowing: true)
    text.nullable?(overflow_frame.schema).should be_true
  end

  it "is a different expression from both other modes, so CSE cannot merge them" do
    strict = col("big").cast(Arrow::DataType.int8)
    loose = col("big").cast(Arrow::DataType.int8, strict: false)
    wrapping = col("big").cast(Arrow::DataType.int8, overflowing: true)

    keys = [strict.key, loose.key, wrapping.key]
    keys.uniq.size.should eq(3)
    wrapping.same_as?(strict).should be_false
    wrapping.same_as?(loose).should be_false
  end
end
